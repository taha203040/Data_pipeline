import {
  Body,
  Controller,
  HttpCode,
  HttpStatus,
  Post,
  ServiceUnavailableException,
} from '@nestjs/common';
import { CreateTransactionDto } from './dto/create-transaction.dto';
import { TransactionsService } from './transactions.service';

@Controller('transactions')
export class TransactionsController {
  constructor(private readonly service: TransactionsService) {}

  /** 202: accepted for asynchronous processing. The final result arrives on transaction.succeeded / .failed. */
  @Post()
  @HttpCode(HttpStatus.ACCEPTED)
  async create(@Body() body: CreateTransactionDto) {
    try {
      return await this.service.request(body);
    } catch {
      // The original mapped every error to 404.
      throw new ServiceUnavailableException(
        'Could not queue the transaction, please retry',
      );
    }
  }
}
