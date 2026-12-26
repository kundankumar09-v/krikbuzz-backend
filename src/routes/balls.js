const express = require('express');
const router = express.Router();
const { authenticate } = require('../middleware/auth');
const { getBallsAfter } = require('../services/ballService');
const Match = require('../models/Match');

// Get balls after seq
router.get('/:id/balls', authenticate, async (req, res) => {
  try {
    const { since } = req.query;
    const balls = await getBallsAfter(req.params.id, since);
    res.json({ balls });
  } catch (err) {
    console.error('Balls error:', err);
    res.status(500).json({ error: 'Failed to fetch balls' });
  }
});

// Get scorecard
router.get('/:id/scorecard', authenticate, async (req, res) => {
  try {
    const { getScorecard } = require('../utils/scorecard');
    const balls = await require('../models/Ball').find({ matchId: req.params.id }).sort({ seq: 1 }).lean();
    const match = await Match.findById(req.params.id).lean();
    if (!match) return res.status(404).json({ error: 'Match not found' });

    const calculatedScorecard = getScorecard(balls, match);
    const hasProviderScorecard = match.dataSource !== 'simulator'
      && Number.isFinite(match.providerScorecard?.runs);
    const scorecard = {
      ...(hasProviderScorecard ? match.providerScorecard : calculatedScorecard),
      dataSource: match.dataSource,
      providerStatus: match.providerStatus,
      providerLastFetched: match.providerLastFetched || null,
      scorecardAvailable: hasProviderScorecard || balls.length > 0,
    };
    res.json(scorecard);
  } catch (err) {
    console.error('Scorecard error:', err);
    res.status(500).json({ error: 'Failed to fetch scorecard' });
  }
});

module.exports = router;