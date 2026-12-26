const Prediction = require('../models/Prediction');
const Match = require('../models/Match');
const User = require('../models/User');
const { bucketForRuns, scorePrediction } = require('../utils/scorecard');
const { broadcastPredictionScored } = require('./wsService');

async function submitPrediction(matchId, userId, { innings, over, bucket }) {
  const match = await Match.findById(matchId);
  if (!match) throw new Error('Match not found');

  const inningsNum = Number(innings);
  const overNum = Number(over);
  if (!Number.isInteger(inningsNum) || inningsNum < 1 || inningsNum > 2
    || !Number.isInteger(overNum) || overNum < 1 || overNum > 20) {
    throw new Error('Valid innings (1-2) and over (1-20) numbers are required');
  }

  const overKey = `${inningsNum}-${overNum}`;
  if (match.lockedOvers && match.lockedOvers.includes(overKey)) {
    throw new Error('Predictions are locked for this over');
  }

  if (!['0-5', '6-10', '11+'].includes(bucket)) {
    throw new Error('Invalid bucket. Must be 0-5, 6-10, or 11+');
  }

  // Atomic upsert: either returns existing prediction or creates a new one.
  // This prevents race conditions where concurrent requests could both pass
  // the "exists" check and create duplicate predictions.
  // A compound unique index on { matchId: 1, userId: 1, innings: 1, over: 1 }
  // should be created in the database schema to enforce uniqueness at the DB level.
  const prediction = await Prediction.findOneAndUpdate(
    { matchId, userId, innings: inningsNum, over: overNum },
    { $set: { bucket, createdAt: new Date() } },
    { new: true, upsert: true }
  );

  return {
    id: prediction._id,
    matchId: prediction.matchId,
    userId: prediction.userId,
    innings: prediction.innings,
    over: prediction.over,
    bucket: prediction.bucket,
    points: prediction.points,
  };
}

async function scoreOver(matchId, innings, over, totalRuns) {
  const actualBucket = bucketForRuns(totalRuns);

  const predictions = await Prediction.find({ matchId, innings, over });

  for (const p of predictions) {
    p.points = scorePrediction(p.bucket, actualBucket);
    await p.save();
  }

  broadcastPredictionScored(matchId, innings, over, actualBucket);
}

async function getLeaderboard(matchId) {
  const predictions = await Prediction.find({ matchId, points: { $ne: null } }).lean();

  const userPoints = new Map();
  for (const p of predictions) {
    const current = userPoints.get(p.userId) || 0;
    userPoints.set(p.userId, current + p.points);
  }

  const userIds = Array.from(userPoints.keys());
  const users = userIds.length
    ? await User.find({ _id: { $in: userIds } }).select('name').lean()
    : [];
  const nameMap = new Map(users.map((u) => [u._id.toString(), u.name]));

  const entries = userIds.map((userId) => ({
    userId,
    name: nameMap.get(userId) || 'Unknown',
    totalPoints: userPoints.get(userId),
  }));

  entries.sort((a, b) => b.totalPoints - a.totalPoints);
  return entries;
}

async function getMyPredictions(matchId, userId, innings, over) {
  const query = { matchId, userId };
  if (!Number.isNaN(innings) && innings >= 1) query.innings = innings;
  if (!Number.isNaN(over) && over >= 1) query.over = over;

  const predictions = await Prediction.find(query).lean();
  return predictions.map(p => ({
    id: p._id,
    matchId: p.matchId,
    userId: p.userId,
    innings: p.innings,
    over: p.over,
    bucket: p.bucket,
    points: p.points,
  }));
}

module.exports = { submitPrediction, scoreOver, getLeaderboard, getMyPredictions };
