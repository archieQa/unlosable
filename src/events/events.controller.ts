import { BadRequestException, Body, Controller, Get, Headers, HttpCode, NotFoundException, Param, ParseIntPipe, Post, Res } from '@nestjs/common';
import type { Response } from 'express';
import { DlqService } from './dlq.service';
import { EventsService } from './events.service';

@Controller()
export class EventsController {
  constructor(private readonly events: EventsService, private readonly dlq: DlqService) {}

  @Post('events')
  async create(
    @Headers('idempotency-key') key: string | undefined,
    @Body() body: { type?: string; payload?: unknown },
    @Res({ passthrough: true }) res: Response,
  ) {
    if (!key || key.length > 200) throw new BadRequestException('Idempotency-Key header is required (≤200 chars)');
    if (!body?.type || typeof body.type !== 'string') throw new BadRequestException('body.type is required');
    const out = await this.events.accept(key, body.type, body.payload ?? {});
    res.status(out.duplicate ? 200 : 202);
    return { id: out.id, duplicate: out.duplicate };
  }

  @Get('events/:id')
  async get(@Param('id', ParseIntPipe) id: number) {
    const e = await this.events.get(id);
    if (!e) throw new NotFoundException();
    return e;
  }

  @Get('stats')
  stats() {
    return this.events.stats();
  }

  @Post('dlq/replay')
  @HttpCode(200)
  replay() {
    return this.dlq.replayAll();
  }

  @Get('health')
  health() {
    return { ok: true };
  }
}
