import express from 'express';
import crypto from 'crypto';
import { Queue } from 'bullmq';
import IORedis from 'ioredis';

const app = express();
const PORT = process.env.PORT || 3000;
const WEBHOOK_SECRET = process.env.WEBHOOK_SECRET; // Shared secret with provider

// Connect to Redis
const redisConnection = new IORedis(process.env.REDIS_URL || 'redis://127.0.0.1:6379');
const transactionQueue = new Queue('transaction-processing', { connection: redisConnection });

// Enterprise webhooks require raw bodies for accurate cryptographic signature verification
app.use(express.json({
  verify: (req, res, buf) => {
    req.rawBody = buf;
  }
}));

// Webhook Endpoint
app.post('/api/v1/webhooks/transactions', async (req, res) => {
  const signature = req.headers['x-enterprise-signature'];
  const timestamp = req.headers['x-enterprise-timestamp'];

  // 1. Security Guard: Verify Signature
  if (!signature || !timestamp) {
    return res.status(401).json({ error: 'Missing security headers' });
  }

  // Prevent replay attacks by rejecting payloads older than 5 minutes
  const fiveMinutesAgo = Math.floor(Date.now() / 1000) - 300;
  if (parseInt(timestamp) < fiveMinutesAgo) {
    return res.status(400).json({ error: 'Webhook payload expired (replay attack protection)' });
  }

  const hmac = crypto.createHmac('sha256', WEBHOOK_SECRET);
  hmac.update(`${timestamp}.${req.rawBody}`);
  const expectedSignature = hmac.digest('hex');

  if (!crypto.timingSafeEqual(Buffer.from(signature), Buffer.from(expectedSignature))) {
    return res.status(401).json({ error: 'Invalid signature verification failed' });
  }

  const payload = req.body;
  const transactionId = payload.id; // e.g., tx_98317239

  try {
    // 2. Reliability Guard: Idempotency (Deduplication)
    // Set a lock in Redis that expires in 24 hours to prevent processing twice
    const isUnique = await redisConnection.set(
      `webhook:idempotency:${transactionId}`, 
      'processed', 
      'NX', 
      'EX', 86400
    );

    if (!isUnique) {
      // Enterprise best practice: Return 200/202 if it's a duplicate we already know about.
      // This stops the provider from aggressively retrying a webhook we already processed.
      return res.status(202).json({ message: 'Duplicate transaction ignored, already processing/processed.' });
    }

    // 3. Performance Guard: Offload to Queue
    // Push into BullMQ. Specifying jobId enforces BullMQ-level deduplication as well.
    await transactionQueue.add('process-tx', payload, { jobId: transactionId });

    // Instantly respond to provider within < 200ms
    return res.status(202).json({ status: 'accepted', transactionId });

  } catch (error) {
    console.error('Webhook ingestion failed:', error);
    // Remove the idempotency lock so the retried webhook can try again
    await redisConnection.del(`webhook:idempotency:${transactionId}`);
    return res.status(500).json({ error: 'Internal server error processing webhook' });
  }
});

app.listen(PORT, () => console.log(`Webhook engine online on port ${PORT}`));
