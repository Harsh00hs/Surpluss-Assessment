import { Body, Controller, Get, HttpCode, HttpStatus, Param, Post } from '@nestjs/common';
import { WebhooksService } from './webhooks.service';

@Controller()
export class WebhooksController {
  constructor(private readonly service: WebhooksService) {}

  @Post('webhooks')
  @HttpCode(HttpStatus.ACCEPTED)
  ingest(@Body() body: unknown) { return this.service.ingest(body); }

  @Get('events')
  list() { return this.service.list(); }

  @Post('events/:eventId/retry')
  @HttpCode(HttpStatus.ACCEPTED)
  retry(@Param('eventId') eventId: string) { return this.service.retry(eventId); }

  @Get('health')
  health() { return this.service.health(); }
}
