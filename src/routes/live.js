const express = require('express');
const router = express.Router();
const { authenticate } = require('../middleware/auth');
const Match = require('../models/Match');
const { getProvider, startMatchPolling } = require('../services/liveDataService');

function handleProviderError(res, err) {
  if (err.code === 'LIVE_PROVIDER_NOT_CONFIGURED') {
    return res.status(503).json({ error: err.message });
  }

  console.error('Live cricket provider request failed:', err.message);
  return res.status(502).json({ error: 'Live cricket data is temporarily unavailable.' });
}

function configuredProvider() {
  const providerName = process.env.LIVE_DATA_PROVIDER || 'sportmonks';
  if (providerName === 'simulator') {
    const error = new Error('Live fixtures are unavailable while the demo simulator is enabled.');
    error.code = 'LIVE_PROVIDER_NOT_CONFIGURED';
    throw error;
  }

  const provider = getProvider(providerName);
  if (!provider) throw new Error(`Unsupported live data provider: ${providerName}`);
  return provider;
}

router.get('/matches', authenticate, async (req, res) => {
  try {
    const provider = configuredProvider();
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
  if (!fixtureId) {
    return res.status(422).json({ error: 'A valid live fixture ID is required.' });
  }

  try {
    const provider = configuredProvider();
    const fixture = await provider.getFixture(fixtureId);
    if (!fixture) {
      return res.status(404).json({ error: 'Fixture not found from provider.' });
    }
    const liveMatch = provider.normalizeMatch(fixture);
    if (liveMatch.status !== 'LIVE') {
      return res.status(409).json({ error: 'This fixture is no longer live.' });
    }

    const match = await Match.findByIdAndUpdate(
      liveMatch.id || fixtureId,
      {
        $set: {
          name: liveMatch.name,
          status: liveMatch.status || 'LIVE',
          dataSource: provider.getName(),
          providerScorecard: liveMatch.scorecard || undefined,
          currentInnings: liveMatch.scorecard?.currentInnings,
          currentOver: liveMatch.scorecard?.currentOver,
          providerLastFetched: new Date(),
          providerStatus: 'active',
        },
      },
      { new: true, upsert: true, setDefaultsOnInsert: true }
    );

    await startMatchPolling(match._id, provider, fixture);
    res.json({ matchId: String(match._id), match: liveMatch });
  } catch (err) {
    handleProviderError(res, err);
  }
});

module.exports = router;
