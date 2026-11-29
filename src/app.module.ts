import { Module } from '@nestjs/common';
import { DbModule } from './db/db.module';
import { DlqService } from './events/dlq.service';
import { EventsController } from './events/events.controller';
import { EventsService } from './events/events.service';
import { OutboxRelay } from './relay/outbox.relay';
import { DeliveryWorker } from './worker/delivery.worker';

@Module({
  imports: [DbModule],
  controllers: [EventsController],
  providers: [EventsService, DlqService],
})
export class ApiModule {}

@Module({ imports: [DbModule], providers: [OutboxRelay] })
export class RelayModule {}

@Module({ imports: [DbModule], providers: [DeliveryWorker] })
export class WorkerModule {}
