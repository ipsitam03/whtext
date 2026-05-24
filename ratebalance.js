import { Worker } from 'bullmq';
import IORedis from 'ioredis';

const redisConnection = new IORedis(process.env.REDIS_URL || 'redis://127.0.0.1:6379');

const worker = new Worker('transaction-processing', async (job) => {
  const transaction = job.data;
  console.log(`Processing transaction ${transaction.id} for amount: ${transaction.amount} ${transaction.currency}`);

  // Wrap inside a database transaction
  try {
    // 1. Update internal ledger/database
    await db.ledger.create({ data: { ... } });
    
    // 2. Trigger downstream events (e.g., ERP synchronization, user notifications)
    await erp.syncTransaction(transaction);
    
    // 3. Simulate processing time
    await new Promise(resolve => setTimeout(resolve, 1500)); 
    
    console.log(`Transaction ${transaction.id} processed successfully.`);
  } catch (dbError) {
    console.error(`Database storage failed for ${transaction.id}:`, dbError);
    // Throwing an error tells BullMQ to automatically retry the job based on your backoff settings
    throw dbError; 
  }
}, { 
  connection: redisConnection,
  concurrency: 5 // Process up to 5 transactions concurrently per worker instance
});

worker.on('failed', (job, err) => {
  console.error(`Job ${job.id} failed definitively: ${err.message}`);
  // Alert engineering team via PagerDuty/Slack here if retries fail
});
