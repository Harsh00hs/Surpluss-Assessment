import 'reflect-metadata';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app.module';
import { migrate, pool } from './database';

async function main() {
  await migrate();
  const app = await NestFactory.create(AppModule);
  app.enableCors({ origin: true });
  const port = Number(process.env.PORT ?? 3001);
  await app.listen(port, '0.0.0.0');
  console.log(`API listening on ${port}`);
}

main().catch(async (error) => { console.error(error); await pool.end(); process.exit(1); });
