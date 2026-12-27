const express = require('express');
const axios = require('axios');
const router = express.Router();
const { authenticate } = require('../middleware/auth');
const Match = require('../models/Match');
const { getProvider, startMatchPolling } = require('../services/liveDataService');

const RAPIDAPI_HOST = 'cricket-live-line1.p.rapidapi.com';

function getRapidApiKey() {
  return process.env['X-RapidAPI-Key'] || process.env.RAPIDAPI_KEY || '';
}

function normalizeRapidMatch(m) {
  const scoreA = m.team_a_scores ? `${m.team_a_short || m.team_a} ${m.team_a_scores}${m.team_a_over ? ` (${m.team_a_over})` : ''}` : '';
  const scoreB = m.team_b_scores ? `${m.team_b_short || m.team_b} ${m.team_b_scores}${m.team_b_over ? ` (${m.team_b_over})` : ''}` : '';
  const score = [scoreA, scoreB].filter(Boolean).join(' • ');

  return {
    id: String(m.match_id),
    name: `${m.team_a} vs ${m.team_b}`,
    status: m.match_status === 'Live' ? 'LIVE' : 'UPCOMING',
    matchType: m.match_type || '',
    series: m.series || '',
    venue: m.venue || '',
    score,
    statusText: m.toss || m.result || m.matchs || '',
    startingAt: m.date_time || '',
  };
}

async function fetchRapidHome() {
  const apiKey = getRapidApiKey();
  const res = await axios.get(`https://${RAPIDAPI_HOST}/home`, {
    headers: {
      'x-rapidapi-key': apiKey,
      'x-rapidapi-host': RAPIDAPI_HOST,
    },
    timeout: 12000,
  });
  return Array.isArray(res.data?.data) ? res.data.data : [];
}

function handleProviderError(res, err) {
  if (err.code === 'LIVE_PROVIDER_NOT_CONFIGURED') {
    return res.status(503).json({
      error: 'Live cricket data is not configured. Set X-RapidAPI-Key or SPORTMONKS_API_TOKEN in backend/.env.',
    });
  }

  console.error('Live cricket provider request failed:', err.message);
  return res.status(502).json({ error: 'Live cricket data is temporarily unavailable.' });
}

router.get('/matches', authenticate, async (req, res) => {
  try {
    if (getRapidApiKey()) {
      const items = await fetchRapidHome();
      const matches = items.filter((m) => m.match_status === 'Live').map(normalizeRapidMatch);
      const upcomingMatches = items.filter((m) => m.match_status === 'Upcoming').map(normalizeRapidMatch);
      return res.json({ matches, upcomingMatches });
    }

    const provider = getProvider('sportmonks');
    const [matches, upcomingMatches] = await Promise.all([
      provider.getLiveMatches(),
      provider.getUpcomingMatches(),
    ]);
    res.json({ matches, upcomingMatches });
  } catch (err) {
    handleProviderError(res, err);
  }
});

router.post('/matches/select', authenticate, async (req, res) => {
  const fixtureId = String(req.body?.fixtureId || '').trim();
  if (!/^\d+$/.test(fixtureId)) {
    return res.status(422).json({ error: 'A valid live fixture ID is required.' });
  }

  try {
    if (getRapidApiKey()) {
      const items = await fetchRapidHome();
      const found = items.find((m) => String(m.match_id) === fixtureId);
      if (!found) {
        return res.status(404).json({ error: 'Fixture not found.' });
      }
      const liveMatch = normalizeRapidMatch(found);
      if (liveMatch.status !== 'LIVE') {
        return res.status(409).json({ error: 'This fixture is not live yet.' });
      }

      const inningKey = String(found.current_inning || 1);
      const candidates = [
        found.team_b_score?.[inningKey],
        found.team_a_score?.[inningKey],
        ...Object.values(found.team_b_score || {}),
        ...Object.values(found.team_a_score || {}),
      ].filter((v) => v && typeof v === 'object' && 'score' in v);

      const activeScore = candidates.find((v) => Number(v.score) > 0 || Number(v.ball) > 0) || candidates[0] || {};
      const parsedOver = parseInt(String(activeScore.over || found.team_a_over || found.team_b_over || '1').split('.')[0], 10) || 1;
      const runs = Number(activeScore.score) || 0;
      const wickets = Number(activeScore.wicket) || 0;
      const oversNum = parseFloat(activeScore.over || found.team_a_over || found.team_b_over || '0') || 0;
      const legalBalls = Number(activeScore.ball) || (Math.floor(oversNum) * 6 + Math.round((oversNum % 1) * 10));
      const runRate = legalBalls > 0 ? Math.round((runs / (legalBalls / 6)) * 100) / 100 : 0;
      const currentInnings = parseInt(found.current_inning, 10) || 1;

      const match = await Match.findByIdAndUpdate(
        liveMatch.id,
        {
          $set: {
            name: liveMatch.name,
            status: liveMatch.status,
            dataSource: 'rapidapi',
            score: liveMatch.score,
            statusText: liveMatch.statusText,
            currentInnings,
            currentOver: parsedOver,
            providerStatus: 'LIVE',
            providerLastFetched: new Date(),
            providerScorecard: {
              runs,
              wickets,
              overs: oversNum,
              runRate,
              currentInnings,
              currentOver: parsedOver,
              ballsInCurrentOver: legalBalls % 6,
            },
          },
        },
        { new: true, upsert: true, setDefaultsOnInsert: true }
      );

      return res.json({ matchId: String(match._id), match: liveMatch });
    }

    const provider = getProvider('sportmonks');
    const fixture = await provider.getFixture(fixtureId);
    const liveMatch = provider.normalizeMatch(fixture);
    if (liveMatch.status !== 'LIVE') {
      return res.status(409).json({ error: 'This fixture is not live yet.' });
    }

    const match = await Match.findByIdAndUpdate(
      liveMatch.id,
      {
        $set: {
          name: liveMatch.name,
          status: liveMatch.status,
          dataSource: provider.getName(),
        },
      },
      { new: true, upsert: true, setDefaultsOnInsert: true }
    );

    await startMatchPolling(liveMatch.id, provider, fixture);
    res.json({ matchId: String(match._id), match: liveMatch });
  } catch (err) {
    handleProviderError(res, err);
  }
});

module.exports = router;
