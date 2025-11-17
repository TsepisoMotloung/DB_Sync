
// routes/health.js
import express from 'express';
import { syncService } from '../lib/db-sync/sync-service.js';

const router = express.Router();

router.get('/', async (req, res) => {
  try {
    const status = await syncService.getStatus();
    
    const isHealthy = status.isRunning && !status.error;
    
    res.status(isHealthy ? 200 : 503).json({
      healthy: isHealthy,
      service: 'database-sync',
      ...status,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    res.status(503).json({
      healthy: false,
      service: 'database-sync',
      error: error.message,
      timestamp: new Date().toISOString()
    });
  }
});

export default router;