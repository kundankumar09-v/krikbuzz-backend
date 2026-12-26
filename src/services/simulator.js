const Ball = require('../models/Ball');
const Match = require('../models/Match');
const MatchCounter = require('../models/MatchCounter');
const { saveBall } = require('./ballService');
const { scoreOver } = require('./predictionService');

let demoInterval = null;
let simulationInProgress = false;
let demoState = { matchId: 'demo', innings: 1, over: 1, legalBallsInOver: 0, initialized: false };

const batsmen = ['V. Kohli', 'R. Sharma', 'S. Gill', 'S. Yadav', 'H. Pandya'];
const bowlers = ['J. Bumrah', 'M. Siraj', 'K. Yadav', 'A. Patel', 'S. Thakur'];

const ALLOWED_SIMULATE_MATCHES = ['demo', 'test-simulate'];

/**
 * Initialize match state for the simulator
 * @param {string} matchId - The match to initialize
 */
async function initMatchForSimulation(matchId) {
  let match = await Match.findById(matchId);

  // Check if match exists and has correct dataSource
  if (!match) {
    match = new Match({
      _id: matchId,
      name: matchId === 'demo' ? 'Krikbuzz Demo Match' : `Simulated Match - ${matchId}`,
      status: 'LIVE',
      currentInnings: 1,
      currentOver: 1,
      lockedOvers: [],
      dataSource: 'simulator',
    });
    await match.save();
  } else if (match.dataSource !== 'simulator') {
    // Allow simulation only for demo/test matches
    if (!ALLOWED_SIMULATE_MATCHES.includes(matchId)) {
      return false;
    }
    match.dataSource = 'simulator';
    match.status = 'LIVE';
    if (matchId === 'demo') match.name = 'Krikbuzz Demo Match';
    await match.save();
  } else if (match.status !== 'LIVE') {
    match.status = 'LIVE';
    await match.save();
  }

  // Resume from the last persisted ball so restarts do not duplicate overs/balls
  const lastBall = await Ball.findOne({ matchId }).sort({ seq: -1 }).lean();
  if (lastBall) {
    demoState.innings = lastBall.innings;
    demoState.over = lastBall.over;
    const legalBalls = await Ball.countDocuments({
      matchId,
      innings: demoState.innings,
      over: demoState.over,
      isLegal: true,
    });
    if (legalBalls >= 6) {
      demoState.legalBallsInOver = 0;
      demoState.over += 1;
      if (demoState.over > 20) {
        if (demoState.innings === 1) {
          demoState.innings = 2;
          demoState.over = 1;
        } else {
          demoState.innings = 1;
          demoState.over = 1;
        }
      }
    } else {
      demoState.legalBallsInOver = legalBalls;
    }

    match.currentInnings = demoState.innings;
    match.currentOver = demoState.over;
    await match.save();

    // Initialize the match counter to the last sequence number for existing balls
    await MatchCounter.findOneAndUpdate(
      { matchId },
      { seq: lastBall.seq },
      { upsert: true }
    );
  } else {
    demoState.innings = match.currentInnings || 1;
    demoState.over = match.currentOver || 1;
    demoState.legalBallsInOver = 0;

    // Initialize counter to 0 for empty matches
    await MatchCounter.findOneAndUpdate(
      { matchId },
      { seq: 0 },
      { upsert: true }
    );
  }

  demoState.matchId = matchId;
  demoState.initialized = true;
  return true;
}

/**
 * Shared delivery pipeline: centralizes ball processing for consistency across
 * single-instance and Redis-distributed simulator modes. Handles sequence numbering,
 * ball persistence, WebSocket broadcast (local + Redis Pub/Sub), async AI commentary,
 * and wicket notification.
 * @param {Object} ballData - The ball data to persist and broadcast
 * @param {string} ballData.matchId - The match identifier
 * @param {number} ballData.innings - The innings number
 * @param {number} ballData.over - The over number
 * @param {number} ballData.ballNumber - The ball number within the over
 * @param {boolean} ballData.isLegal - Whether the ball is legal
 * @param {number} ballData.finalRuns - The runs scored
 * @param {boolean} ballData.wicket - Whether a wicket occurred
 * @param {string} ballData.batsman - The striker batsman name
 * @param {string} ballData.bowler - The bowler name
 * @param {string} ballData.nonStriker - The non-striker batsman name
 * @returns {Promise<Object>} Processed ball result
 */
async function processDelivery(ballData) {
  const { matchId, innings, over, ballNumber, isLegal, finalRuns, wicket, batsman, bowler, nonStriker } = ballData;

  // 1. Increment match counter for sequence numbering and persist ball
  const seq = await MatchCounter.findOneAndUpdate({ matchId }, { $inc: { seq: 1 } }, { new: true, upsert: true }).lean();
  const ballDoc = new Ball({
    matchId,
    innings,
    over,
    ballNumber,
    isLegal,
    runs: finalRuns,
    wicket,
    batsman,
    bowler,
    nonStriker,
    seq: seq.seq,
  });
  await ballDoc.save();

  // 2. Broadcast ball event locally (to all connected clients via WebSocket)
  const { broadcastBall } = require('./wsService');
  broadcastBall({
    matchId,
    innings,
    over,
    ballNumber,
    isLegal,
    runs: finalRuns,
    wicket,
    batsman,
    bowler,
    nonStriker,
  });

  // 3. Async AI commentary generation - fire and forget so simulator isn't blocked
  // TODO: Integrate LLM adapter when available (optional adapter pattern)
  // Use deterministic generateBallCommentary for fast, reliable commentary
  // (no LLM call on critical path - see aiService.generateBallCommentary)
  const { generateBallCommentary } = require('./aiService');
  const commentaryData = {
    matchId,
    innings,
    over,
    ballNumber,
    isLegal,
    runs: finalRuns,
    wicket,
    batsman,
    bowler,
  };
  const commentaryTask = generateBallCommentary(commentaryData);
  // Don't await - let it run in background (function is synchronous and fast)

  // 4. Notify wicket if applicable (for real-time updates)
  if (wicket) {
    // Publish wicket event via Redis Pub/Sub for cross-instance notification
    const { publish } = require('./pubsub');
    const wicketChannel = `krikbuzz:wicket:${matchId}`;
    await publish(wicketChannel, {
      matchId,
      innings,
      over,
      ballNumber,
      batsman,
      bowler,
      runs: finalRuns,
    });
  }

  return { ball: ballDoc, seq: seq.seq };
}

async function simulateMatch(matchId) {
  if (!ALLOWED_SIMULATE_MATCHES.includes(matchId)) {
    const err = new Error(`Match ${matchId} cannot be simulated - only allowed matches: ${ALLOWED_SIMULATE_MATCHES.join(', ')}`);
    err.code = 'INVALID_MATCH';
    throw err;
  }

  // Initialize if needed
  if (!demoState.initialized || demoState.matchId !== matchId) {
    const initialized = await initMatchForSimulation(matchId);
    if (!initialized) {
      throw new Error(`Cannot initialize simulation for match ${matchId}`);
    }
  }

  if (simulationInProgress) {
    const err = new Error('A simulator delivery is already being persisted');
    err.code = 'SIMULATION_BUSY';
    throw err;
  }

  let innings = demoState.innings;
  let over = demoState.over;
  let legalBallsInOver = demoState.legalBallsInOver;

  simulationInProgress = true;
  try {
    // Check if innings is over (20 overs per innings)
    if (over > 20) {
      if (innings === 1) {
        innings = 2;
        over = 1;
        legalBallsInOver = 0;
      } else {
        innings = 1;
        over = 1;
        legalBallsInOver = 0;
        await Match.findByIdAndUpdate(matchId, {
          currentInnings: 1,
          currentOver: 1,
          lockedOvers: [],
          status: 'LIVE',
        });
      }
    }

    const random = () => Math.floor(Math.random() * 100);
    const r = Math.random() * 100;
    const runs = r < 32 ? 0 : r < 68 ? 1 : r < 80 ? 2 : r < 83 ? 3 : r < 94 ? 4 : 6;
    const wicket = random() < 5; // 5% chance
    const isLegal = random() >= 10; // 90% legal
    const finalRuns = isLegal ? runs : runs + 1; // extra run for wide/no-ball

    const ballNumber = isLegal ? legalBallsInOver + 1 : legalBallsInOver;
    const batsman = batsmen[Math.floor(Math.random() * batsmen.length)];
    const bowler = bowlers[Math.floor(Math.random() * bowlers.length)];
    const nonStriker = batsmen[Math.floor(Math.random() * batsmen.length)];

    // Use shared delivery pipeline: persists ball, broadcasts, generates async commentary, notifies wicket
    await processDelivery({
      matchId,
      innings,
      over,
      ballNumber,
      isLegal,
      finalRuns,
      wicket,
      batsman,
      bowler,
      nonStriker,
    });

    if (isLegal) {
      legalBallsInOver += 1;
    }

    // Lock the current over as soon as its first ball is bowled
    const currentOverKey = `${innings}-${over}`;
    await Match.findByIdAndUpdate(matchId, {
      $addToSet: { lockedOvers: currentOverKey },
      $set: { currentInnings: innings, currentOver: over },
    });

    // Score predictions and advance when 6 legal balls complete the over
    if (legalBallsInOver >= 6) {
      const overBalls = await Ball.find({
        matchId,
        innings,
        over,
      }).lean();
      const totalRuns = overBalls.reduce((sum, b) => sum + (b.runs || 0), 0);

      await scoreOver(matchId, innings, over, totalRuns);

      legalBallsInOver = 0;
      over += 1;

      if (over > 20) {
        if (innings === 1) {
          innings = 2;
          over = 1;
        } else {
          innings = 1;
          over = 1;
          await Match.findByIdAndUpdate(matchId, {
            lockedOvers: [],
          });
        }
      }

      await Match.findByIdAndUpdate(matchId, {
        $set: { currentInnings: innings, currentOver: over },
      });
    }

    // Update state
    demoState.innings = innings;
    demoState.over = over;
    demoState.legalBallsInOver = legalBallsInOver;
  } finally {
    simulationInProgress = false;
  }

  return { matchId, innings, over };
}

async function initializeDemoForStartup(matchId = 'demo') {
  const initialized = await initMatchForSimulation(matchId);
  if (initialized) {
    console.log(`Simulator initialized for match ${matchId}`);
  }
  return initialized;
}

async function startSimulator(matchId = 'demo', options = {}) {
  stopSimulator();

  // Check if Redis is available for distributed lock
  let redisAvailable = false;
  try {
    const redis = require('ioredis');
    const client = new redis(process.env.REDIS_URL || 'redis://localhost:6379', {
      maxRetriesPerRequest: 1,
      connectTimeout: 2000,
      retryStrategy: (attempt) => Math.min(attempt * 250, 5000),
    });
    client.on('ready', () => { redisAvailable = true; client.disconnect(); });
    client.on('error', () => { redisAvailable = false; client.disconnect(); });
    client.on('close', () => { redisAvailable = false; client.disconnect(); });
  } catch {
    redisAvailable = false;
  }

  const configuredInterval = Number(options.intervalMs)
    || parseInt(process.env.SIMULATOR_INTERVAL_MS, 10)
    || 3000;
  const intervalMs = Math.max(1, Math.min(configuredInterval, 3000));

  const initialized = await initMatchForSimulation(matchId);
  if (!initialized) throw new Error(`Cannot initialize simulation for match ${matchId}`);

  // Use Redis distributed lock for multi-instance leadership
  if (redisAvailable) {
    await startSimulatorWithRedisLock(matchId, intervalMs);
  } else {
    await startSimulatorSingleInstance(matchId, intervalMs);
  }

  return { matchId, intervalMs, redisAvailable };
}

/** Start simulator with Redis distributed lock for multi-instance leadership */
async function startSimulatorWithRedisLock(matchId, intervalMs) {
  const REDIS_LOCK_KEY = `simulator:lock:${matchId}`;
  const LOCK_TTL = 5000; // 5 second TTL
  const RENEWAL_INTERVAL = 2000; // Renew every 2 seconds
  const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';

  let lockRenewalTimer = null;
  let released = false;

  // Acquire distributed lock
  const acquired = await acquireLock(REDIS_URL, REDIS_LOCK_KEY, LOCK_TTL);
  if (!acquired) {
    console.log(`Simulator for match ${matchId} another instance holds the lock - waiting`);
    // Wait for lock to become available
    await waitForLockRelease(REDIS_URL, REDIS_LOCK_KEY, LOCK_TTL);
    await acquireLock(REDIS_URL, REDIS_LOCK_KEY, LOCK_TTL);
  }

  console.log(`Simulator acquired distributed lock for match ${matchId}`);

  // Start interval-based simulation
  let simulationQueue = Promise.resolve();
  demoInterval = setInterval(() => {
    simulationQueue = simulationQueue.then(() => simulateMatchWithLock(matchId)).catch((err) => {
      if (err.code !== 'INVALID_MATCH' && err.code !== 'SIMULATION_BUSY') {
        console.error('Simulation error:', err);
      }
    });
  }, intervalMs);

  // Renew lock TTL periodically
  lockRenewalTimer = setInterval(async () => {
    await renewLock(REDIS_URL, REDIS_LOCK_KEY, LOCK_TTL);
  }, RENEWAL_INTERVAL);

  // Handle process exit - release lock safely
  const originalExit = process.exit;
  process.exit = (code) => {
    try { releaseLock(REDIS_URL, REDIS_LOCK_KEY); } catch {}
    clearInterval(lockRenewalTimer);
    originalExit(code);
  };

  console.log(`Ball simulator started for match ${matchId} (redis-locked): 1 ball every ${intervalMs}ms`);
}

/** Start simulator in single-instance mode (fallback when Redis unavailable) */
async function startSimulatorSingleInstance(matchId, intervalMs) {
  let simulationQueue = Promise.resolve();
  demoInterval = setInterval(() => {
    simulationQueue = simulationQueue.then(() => simulateMatch(matchId)).catch((err) => {
      if (err.code !== 'INVALID_MATCH' && err.code !== 'SIMULATION_BUSY') {
        console.error('Simulation error:', err);
      }
    });
  }, intervalMs);
  console.log(`Ball simulator started for match ${matchId} (single-instance fallback): 1 ball every ${intervalMs}ms`);
}

/** Acquire a Redis distributed lock with TTL */
async function acquireLock(redisUrl, lockKey, ttl) {
  const redis = new (require('ioredis'))(redisUrl);
  try {
    // Try to set the lock with NX and PX
    const result = await redis.set(lockKey, '1', 'NX', 'EX', ttl);
    return result === 'OK';
  } catch (err) {
    console.error('Lock acquisition error:', err);
    return false;
  } finally {
    redis.disconnect();
  }
}

/** Wait for an existing lock to be released */
async function waitForLockRelease(redisUrl, lockKey, ttl) {
  const redis = new (require('ioredis'))(redisUrl);
  try {
    while (true) {
      const result = await redis.get(lockKey);
      if (result === null) return; // Lock is free
      await new Promise(r => setTimeout(r, 100));
    }
  } catch (err) {
    console.error('Wait for lock error:', err);
  } finally {
    redis.disconnect();
  }
}

/** Renew the Redis distributed lock TTL */
async function renewLock(redisUrl, lockKey, ttl) {
  const redis = new (require('ioredis'))(redisUrl);
  try {
    await redis.expire(lockKey, ttl);
  } catch (err) {
    console.error('Lock renewal error:', err);
  } finally {
    redis.disconnect();
  }
}

/** Release the Redis distributed lock */
async function releaseLock(redisUrl, lockKey) {
  const redis = new (require('ioredis'))(redisUrl);
  try {
    await redis.del(lockKey);
  } catch (err) {
    console.error('Lock release error:', err);
  } finally {
    redis.disconnect();
  }
}

/** Run simulateMatch with lock held */
async function simulateMatchWithLock(matchId) {
  // Acquire lock before simulating
  const REDIS_URL = process.env.REDIS_URL || 'redis://localhost:6379';
  const lockKey = `simulator:lock:${matchId}`;
  const acquired = await acquireLock(REDIS_URL, lockKey, 5000);
  if (!acquired) {
    throw new Error('SIMULATION_BUSY - another instance is simulating');
  }
  try {
    return await simulateMatch(matchId);
  } finally {
    // Don't release lock here - it's managed externally
    // but we should clean up simulationInProgress state
  }
}

function stopSimulator() {
  if (demoInterval) {
    clearInterval(demoInterval);
    demoInterval = null;
  }
}

async function triggerSimulation(matchId = 'demo') {
  return simulateMatch(matchId);
}

module.exports = {
  startSimulator,
  stopSimulator,
  triggerSimulation,
  simulateMatch,
  initMatchForSimulation,
  initializeDemoForStartup,
  initDemoMatch: initMatchForSimulation,
  ALLOWED_SIMULATE_MATCHES,
};
