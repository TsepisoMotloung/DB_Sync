// lib/db-sync/sync-service.js
import { PrismaClient } from '@prisma/client';
import sql from 'mssql';
import cron from 'node-cron';

const prisma = new PrismaClient();

const mssqlConfig = {
  user: process.env.MSSQL_USER,
  password: process.env.MSSQL_PASSWORD,
  server: process.env.MSSQL_SERVER,
  database: process.env.MSSQL_DATABASE,
  options: {
    encrypt: true,
    trustServerCertificate: false,
    enableArithAbort: true
  },
  pool: {
    max: 10,
    min: 0,
    idleTimeoutMillis: 30000
  }
};

class BiDirectionalSyncService {
  constructor() {
    this.mssqlPool = null;
    this.cronJob = null;
    this.isRunning = false;
    this.syncInProgress = false;
    this.lastSyncTime = null;
    this.lastSyncStatus = null;
    this.syncCount = 0;
    this.errorCount = 0;

    this.tableConfigs = [
      {
        mysqlTable: 'RatingPeriod',
        mssqlTable: 'tblRatingPeriod',
        primaryKey: 'id',
        mysqlPK: 'id',
        mssqlPK: 'RatingPeriodID',
        fields: [
          { mysql: 'periodName', mssql: 'PeriodName', type: 'string' },
          { mysql: 'startDate', mssql: 'StartDate', type: 'date' },
          { mysql: 'endDate', mssql: 'EndDate', type: 'date' },
          { mysql: 'isActive', mssql: 'IsActive', type: 'boolean' },
          { mysql: 'createdBy', mssql: 'CreatedBy', type: 'string' },
          { mysql: 'dateCreated', mssql: 'DateCreated', type: 'datetime' }
        ]
      },
      {
        mysqlTable: 'RatingCategory',
        mssqlTable: 'tblRatingCategory',
        primaryKey: 'id',
        mysqlPK: 'id',
        mssqlPK: 'CategoryID',
        fields: [
          { mysql: 'categoryName', mssql: 'CategoryName', type: 'string' },
          { mysql: 'sortOrder', mssql: 'SortOrder', type: 'int' }
        ]
      },
      {
        mysqlTable: 'RatingAssignment',
        mssqlTable: 'tblRatingAssignment',
        primaryKey: 'id',
        mysqlPK: 'id',
        mssqlPK: 'AssignmentID',
        fields: [
          { mysql: 'ratingPeriodId', mssql: 'RatingPeriodID', type: 'int' },
          { mysql: 'raterUserId', mssql: 'RaterUserID', type: 'int' },
          { mysql: 'raterEmail', mssql: 'RaterEmail', type: 'string' },
          { mysql: 'rateeUserId', mssql: 'RateeUserID', type: 'int' },
          { mysql: 'rateeEmail', mssql: 'RateeEmail', type: 'string' },
          { mysql: 'isCompleted', mssql: 'IsCompleted', type: 'boolean' },
          { mysql: 'dateCompleted', mssql: 'DateCompleted', type: 'datetime' },
          { mysql: 'createdDate', mssql: 'CreatedDate', type: 'datetime' }
        ]
      },
      {
        mysqlTable: 'RatingResponse',
        mssqlTable: 'tblRatingResponse',
        primaryKey: 'id',
        mysqlPK: 'id',
        mssqlPK: 'ResponseID',
        fields: [
          { mysql: 'assignmentId', mssql: 'AssignmentID', type: 'int' },
          { mysql: 'categoryId', mssql: 'CategoryID', type: 'int' },
          { mysql: 'ratingValue', mssql: 'RatingValue', type: 'int' },
          { mysql: 'comment', mssql: 'Comment', type: 'text' },
          { mysql: 'updatedDate', mssql: 'UpdatedDate', type: 'datetime' }
        ]
      },
      {
        mysqlTable: 'AdminReportsLog',
        mssqlTable: 'tblAdminReportsLog',
        primaryKey: 'id',
        mysqlPK: 'id',
        mssqlPK: 'LogID',
        fields: [
          { mysql: 'adminEmail', mssql: 'AdminEmail', type: 'string' },
          { mysql: 'reportType', mssql: 'ReportType', type: 'string' },
          { mysql: 'exportDate', mssql: 'ExportDate', type: 'datetime' }
        ]
      }
    ];
  }

  async initialize() {
    try {
      this.mssqlPool = await sql.connect(mssqlConfig);
      console.log('✅ MSSQL connection established');
      
      await this.validateTables();
      
      this.startCronJob();
      console.log('✅ Sync service started with cron schedule');
    } catch (error) {
      console.error('❌ Sync service initialization failed:', error);
      throw error;
    }
  }

  async validateTables() {
    const validConfigs = [];

    for (const config of this.tableConfigs) {
      try {
        const mysqlExists = await this.checkMySQLTableExists(config.mysqlTable);
        const mssqlExists = await this.checkMSSQLTableExists(config.mssqlTable);

        if (mysqlExists && mssqlExists) {
          validConfigs.push(config);
          console.log(`✅ Table ${config.mysqlTable} <-> ${config.mssqlTable} validated`);
        } else {
          if (!mysqlExists) {
            console.warn(`⚠️ MySQL table ${config.mysqlTable} not found - skipping`);
          }
          if (!mssqlExists) {
            console.warn(`⚠️ MSSQL table ${config.mssqlTable} not found - skipping`);
          }
        }
      } catch (error) {
        console.error(`❌ Error validating ${config.mysqlTable}:`, error);
      }
    }

    this.tableConfigs = validConfigs;
    console.log(`✅ ${validConfigs.length} table(s) ready for sync`);
  }

  async checkMySQLTableExists(tableName) {
    try {
      const result = await prisma.$queryRaw`
        SELECT TABLE_NAME 
        FROM information_schema.TABLES 
        WHERE TABLE_SCHEMA = DATABASE() 
        AND TABLE_NAME = ${tableName}
      `;
      return result.length > 0;
    } catch (error) {
      console.error(`Error checking MySQL table ${tableName}:`, error);
      return false;
    }
  }

  async checkMSSQLTableExists(tableName) {
    try {
      if (!this.mssqlPool) return false;
      
      const result = await this.mssqlPool.request().query(`
        SELECT TABLE_NAME 
        FROM INFORMATION_SCHEMA.TABLES 
        WHERE TABLE_NAME = '${tableName}'
      `);
      return result.recordset.length > 0;
    } catch (error) {
      console.error(`Error checking MSSQL table ${tableName}:`, error);
      return false;
    }
  }

  startCronJob() {
    if (this.cronJob) {
      this.cronJob.stop();
    }
    
    // Run every 5 seconds: */5 * * * * *
    // Run every minute: * * * * *
    // Run every 5 minutes: */5 * * * *
    const cronSchedule = process.env.SYNC_CRON_SCHEDULE || '*/5 * * * * *';
    
    this.cronJob = cron.schedule(cronSchedule, async () => {
      if (!this.syncInProgress) {
        await this.syncAllTables();
      }
    });

    this.isRunning = true;
    console.log(`📅 Cron job scheduled: ${cronSchedule}`);
    
    // Run immediately on start
    this.syncAllTables().catch(console.error);
  }

  stopCronJob() {
    if (this.cronJob) {
      this.cronJob.stop();
      this.cronJob = null;
    }
    this.isRunning = false;
    console.log('⏹️ Cron job stopped');
  }

  async syncAllTables() {
    if (this.syncInProgress) {
      console.log('⏭️ Sync already in progress, skipping...');
      return;
    }

    this.syncInProgress = true;
    const startTime = Date.now();
    
    try {
      console.log('🔄 Starting sync cycle...');
      
      for (const config of this.tableConfigs) {
        await this.syncTable(config);
      }
      
      this.lastSyncTime = new Date();
      this.lastSyncStatus = 'success';
      this.syncCount++;
      
      const duration = Date.now() - startTime;
      console.log(`✅ Sync completed in ${duration}ms`);
    } catch (error) {
      console.error('❌ Error during sync:', error);
      this.lastSyncStatus = 'error';
      this.errorCount++;
    } finally {
      this.syncInProgress = false;
    }
  }

  async syncTable(config) {
    try {
      const mysqlRecords = await this.getMySQLRecords(config);
      const mssqlRecords = await this.getMSSQLRecords(config);

      const mysqlMap = new Map(mysqlRecords.map(r => [r[config.mysqlPK], r]));
      const mssqlMap = new Map(mssqlRecords.map(r => [r[config.mssqlPK], r]));

      const mysqlIds = new Set(mysqlMap.keys());
      const mssqlIds = new Set(mssqlMap.keys());

      const onlyInMySQL = [...mysqlIds].filter(id => !mssqlIds.has(id));
      const onlyInMSSQL = [...mssqlIds].filter(id => !mysqlIds.has(id));
      const inBoth = [...mysqlIds].filter(id => mssqlIds.has(id));

      for (const id of onlyInMySQL) {
        const record = mysqlMap.get(id);
        await this.insertToMSSQL(config, record);
        console.log(`➕ Inserted ${config.mssqlTable} ID ${id} to MSSQL`);
      }

      for (const id of onlyInMSSQL) {
        const record = mssqlMap.get(id);
        await this.insertToMySQL(config, record);
        console.log(`➕ Inserted ${config.mysqlTable} ID ${id} to MySQL`);
      }

      for (const id of inBoth) {
        const mysqlRecord = mysqlMap.get(id);
        const mssqlRecord = mssqlMap.get(id);

        const isDifferent = this.recordsDiffer(config, mysqlRecord, mssqlRecord);
        
        if (isDifferent) {
          const mysqlTime = this.getRecordTimestamp(mysqlRecord);
          const mssqlTime = this.getRecordTimestamp(mssqlRecord);

          if (mysqlTime > mssqlTime) {
            await this.updateMSSQL(config, id, mysqlRecord);
            console.log(`🔄 Updated ${config.mssqlTable} ID ${id} from MySQL`);
          } else if (mssqlTime > mysqlTime) {
            await this.updateMySQL(config, id, mssqlRecord);
            console.log(`🔄 Updated ${config.mysqlTable} ID ${id} from MSSQL`);
          }
        }
      }

    } catch (error) {
      console.error(`❌ Error syncing ${config.mysqlTable}:`, error);
      throw error;
    }
  }

  getRecordTimestamp(record) {
    const timestampFields = ['updatedDate', 'UpdatedDate', 'dateCreated', 'DateCreated', 'createdDate', 'CreatedDate'];
    
    for (const field of timestampFields) {
      if (record[field]) {
        return new Date(record[field]);
      }
    }
    
    return new Date(0);
  }

  recordsDiffer(config, mysqlRecord, mssqlRecord) {
    for (const field of config.fields) {
      const mysqlValue = this.normalizeValue(mysqlRecord[field.mysql], field.type);
      const mssqlValue = this.normalizeValue(mssqlRecord[field.mssql], field.type);

      if (mysqlValue !== mssqlValue) {
        return true;
      }
    }
    return false;
  }

  normalizeValue(value, type) {
    if (value === null || value === undefined) return null;
    
    switch (type) {
      case 'boolean':
        return Boolean(value);
      case 'date':
      case 'datetime':
        return new Date(value).toISOString();
      case 'int':
        return Number(value);
      case 'string':
      case 'text':
        return String(value).trim();
      default:
        return value;
    }
  }

  async getMySQLRecords(config) {
    const tableName = config.mysqlTable;
    
    switch (tableName) {
      case 'RatingPeriod':
        return await prisma.ratingPeriod.findMany();
      case 'RatingCategory':
        return await prisma.ratingCategory.findMany();
      case 'RatingAssignment':
        return await prisma.ratingAssignment.findMany();
      case 'RatingResponse':
        return await prisma.ratingResponse.findMany();
      case 'AdminReportsLog':
        return await prisma.adminReportsLog.findMany();
      default:
        return [];
    }
  }

  async getMSSQLRecords(config) {
    if (!this.mssqlPool) return [];

    const result = await this.mssqlPool.request()
      .query(`SELECT * FROM ${config.mssqlTable}`);
    
    return result.recordset;
  }

  async insertToMSSQL(config, mysqlRecord) {
    if (!this.mssqlPool) return;

    const request = this.mssqlPool.request();
    
    const fields = config.fields.map(f => f.mssql).join(', ');
    const params = config.fields.map((f, i) => `@param${i}`).join(', ');

    config.fields.forEach((field, i) => {
      const value = mysqlRecord[field.mysql];
      this.addSQLParameter(request, `param${i}`, field.type, value);
    });

    await request.query(`
      INSERT INTO ${config.mssqlTable} (${fields})
      VALUES (${params})
    `);
  }

  async insertToMySQL(config, mssqlRecord) {
    const data = {};
    
    config.fields.forEach(field => {
      data[field.mysql] = mssqlRecord[field.mssql];
    });

    switch (config.mysqlTable) {
      case 'RatingPeriod':
        await prisma.ratingPeriod.create({ data });
        break;
      case 'RatingCategory':
        await prisma.ratingCategory.create({ data });
        break;
      case 'RatingAssignment':
        await prisma.ratingAssignment.create({ data });
        break;
      case 'RatingResponse':
        await prisma.ratingResponse.create({ data });
        break;
      case 'AdminReportsLog':
        await prisma.adminReportsLog.create({ data });
        break;
    }
  }

  async updateMSSQL(config, id, mysqlRecord) {
    if (!this.mssqlPool) return;

    const request = this.mssqlPool.request();
    
    const setClause = config.fields
      .map((f, i) => `${f.mssql} = @param${i}`)
      .join(', ');

    config.fields.forEach((field, i) => {
      const value = mysqlRecord[field.mysql];
      this.addSQLParameter(request, `param${i}`, field.type, value);
    });

    request.input('id', sql.Int, id);

    await request.query(`
      UPDATE ${config.mssqlTable}
      SET ${setClause}
      WHERE ${config.mssqlPK} = @id
    `);
  }

  async updateMySQL(config, id, mssqlRecord) {
    const data = {};
    
    config.fields.forEach(field => {
      data[field.mysql] = mssqlRecord[field.mssql];
    });

    const where = { [config.mysqlPK]: id };

    switch (config.mysqlTable) {
      case 'RatingPeriod':
        await prisma.ratingPeriod.update({ where, data });
        break;
      case 'RatingCategory':
        await prisma.ratingCategory.update({ where, data });
        break;
      case 'RatingAssignment':
        await prisma.ratingAssignment.update({ where, data });
        break;
      case 'RatingResponse':
        await prisma.ratingResponse.update({ where, data });
        break;
      case 'AdminReportsLog':
        await prisma.adminReportsLog.update({ where, data });
        break;
    }
  }

  addSQLParameter(request, name, type, value) {
    if (value === null || value === undefined) {
      request.input(name, sql.NVarChar, null);
      return;
    }

    switch (type) {
      case 'string':
        request.input(name, sql.NVarChar(200), value);
        break;
      case 'text':
        request.input(name, sql.NVarChar(sql.MAX), value);
        break;
      case 'int':
        request.input(name, sql.Int, value);
        break;
      case 'boolean':
        request.input(name, sql.Bit, value);
        break;
      case 'date':
        request.input(name, sql.Date, value);
        break;
      case 'datetime':
        request.input(name, sql.DateTime, value);
        break;
    }
  }

  async disconnect() {
    this.stopCronJob();
    
    if (this.mssqlPool) {
      await this.mssqlPool.close();
    }
    
    await prisma.$disconnect();
  }

  async getStatus() {
    return {
      isRunning: this.isRunning,
      syncInProgress: this.syncInProgress,
      tablesMonitored: this.tableConfigs.length,
      lastSyncTime: this.lastSyncTime,
      lastSyncStatus: this.lastSyncStatus,
      totalSyncs: this.syncCount,
      errorCount: this.errorCount,
      cronSchedule: process.env.SYNC_CRON_SCHEDULE || '*/5 * * * * *'
    };
  }
}

export const syncService = new BiDirectionalSyncService();