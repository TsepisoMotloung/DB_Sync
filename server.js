// server.js
import express from 'express';
import cors from 'cors';
import dotenv from 'dotenv';
import { syncService } from './lib/db-sync/sync-service.js';
import healthRouter from './routes/health.js';
import syncRouter from './routes/sync.js';

dotenv.config();

const app = express();
const PORT = process.env.PORT || 3000;

// Middleware
app.use(cors());
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// Request logging
app.use((req, res, next) => {
  console.log(`${new Date().toISOString()} - ${req.method} ${req.path}`);
  next();
});

// Routes
app.use('/api/health', healthRouter);
app.use('/api/sync', syncRouter);

// Root endpoint
app.get('/', (req, res) => {
  res.json({
    service: 'Database Sync Service',
    version: '1.0.0',
    status: 'running'
  });
});

// Error handling middleware
app.use((err, req, res, next) => {
  console.error('Error:', err);
  res.status(500).json({
    success: false,
    error: err.message || 'Internal server error',
    details: process.env.NODE_ENV === 'development' ? err.stack : undefined
  });
});

// 404 handler
app.use((req, res) => {
  res.status(404).json({
    success: false,
    error: 'Route not found'
  });
});

// Initialize sync service on startup
let serverInstance;

async function startServer() {
  try {
    // Initialize the sync service
    await syncService.initialize();
    console.log('✅ Sync service initialized');

    // Start Express server
    serverInstance = app.listen(PORT, () => {
      console.log(`🚀 Server running on port ${PORT}`);
      console.log(`📍 Health check: http://localhost:${PORT}/api/health`);
      console.log(`📍 Sync status: http://localhost:${PORT}/api/sync/status`);
    });
  } catch (error) {
    console.error('❌ Failed to start server:', error);
    process.exit(1);
  }
}

// Graceful shutdown
process.on('SIGTERM', async () => {
  console.log('SIGTERM received, shutting down gracefully...');
  await shutdown();
});

process.on('SIGINT', async () => {
  console.log('SIGINT received, shutting down gracefully...');
  await shutdown();
});

async function shutdown() {
  if (serverInstance) {
    serverInstance.close(() => {
      console.log('HTTP server closed');
    });
  }
  
  await syncService.disconnect();
  console.log('✅ Cleanup complete');
  process.exit(0);
}

// Start the server
startServer();

export default app;