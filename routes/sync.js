// routes/sync.js
import express from 'express';
import { syncService } from '../lib/db-sync/sync-service.js';

const router = express.Router();

// Get sync status
router.get('/status', async (req, res) => {
  try {
    const status = await syncService.getStatus();

    res.json({ 
      success: true, 
      status,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    console.error('Failed to get sync status:', error);
    res.status(500).json({ 
      success: false, 
      error: error.message || 'Failed to get sync status'
    });
  }
});

// Initialize sync service
router.post('/initialize', async (req, res) => {
  try {
    const status = await syncService.getStatus();
    
    if (status.isRunning) {
      return res.json({ 
        success: true, 
        message: 'Sync service already running',
        status
      });
    }

    await syncService.initialize();

    const newStatus = await syncService.getStatus();
    
    res.json({ 
      success: true, 
      message: 'Sync service initialized and started successfully',
      status: newStatus
    });
  } catch (error) {
    console.error('Failed to initialize sync service:', error);
    res.status(500).json({ 
      success: false, 
      error: error.message || 'Failed to initialize sync service',
      details: process.env.NODE_ENV === 'development' ? error.stack : undefined
    });
  }
});

// Manual sync trigger
router.post('/manual', async (req, res) => {
  try {
    const status = await syncService.getStatus();
    
    if (status.syncInProgress) {
      return res.status(409).json({ 
        success: false,
        message: 'Sync already in progress. Please wait.'
      });
    }

    // Trigger manual sync
    await syncService.syncAllTables();

    res.json({ 
      success: true, 
      message: 'Manual sync completed successfully'
    });
  } catch (error) {
    console.error('Failed to perform manual sync:', error);
    res.status(500).json({ 
      success: false, 
      error: error.message || 'Failed to perform manual sync',
      details: process.env.NODE_ENV === 'development' ? error.stack : undefined
    });
  }
});

// Restart sync service
router.post('/restart', async (req, res) => {
  try {
    // Stop current cron job
    syncService.stopCronJob();
    
    // Wait a bit
    await new Promise(resolve => setTimeout(resolve, 1000));
    
    // Reinitialize
    await syncService.initialize();

    const status = await syncService.getStatus();

    res.json({ 
      success: true, 
      message: 'Sync service restarted successfully',
      status
    });
  } catch (error) {
    console.error('Failed to restart sync service:', error);
    res.status(500).json({ 
      success: false, 
      error: error.message || 'Failed to restart sync service'
    });
  }
});

// Stop sync service
router.post('/stop', async (req, res) => {
  try {
    syncService.stopCronJob();

    res.json({ 
      success: true, 
      message: 'Sync service stopped successfully' 
    });
  } catch (error) {
    console.error('Failed to stop sync service:', error);
    res.status(500).json({ 
      success: false, 
      error: error.message || 'Failed to stop sync service'
    });
  }
});

export default router;