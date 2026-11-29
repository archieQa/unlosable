import { NestFactory } from '@nestjs/core';
import { ApiModule, RelayModule, WorkerModule } from './app.module';
import { config } from './config';
import { DbService } from './db/db.service';

/** One codebase, three roles: ROLE=api | relay | worker */
async function bootstrap() {
  const role = process.env.ROLE ?? 'api';
  if (role === 'api') {
    const app = await NestFactory.create(ApiModule, { logger: ['error', 'warn', 'log'] });
    await app.get(DbService).migrate();
    app.enableShutdownHooks();
    await app.listen(config.port);
    console.log(`api listening on :${config.port}`);
  } else {
    const mod = role === 'relay' ? RelayModule : WorkerModule;
    const app = await NestFactory.createApplicationContext(mod, { logger: ['error', 'warn', 'log'] });
    app.enableShutdownHooks();
  }
}
void bootstrap();
