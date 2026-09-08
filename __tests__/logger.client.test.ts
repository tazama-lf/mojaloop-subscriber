// SPDX-License-Identifier: Apache-2.0
import { LoggerService } from '../src/clients/logger.client';

const mockPinoInstance = {
  info: jest.fn(),
  warn: jest.fn(),
  debug: jest.fn(),
  error: jest.fn(),
};
const mockPinoFactory = jest.fn((_options: unknown) => mockPinoInstance);

jest.mock('pino', () => ({
  __esModule: true,
  default: (options: unknown) => mockPinoFactory(options),
}));

describe('LoggerService', () => {
  it('configures pino with the injected name and level, and no transport by default', () => {
    new LoggerService('cch-mla', 'debug', false);

    expect(mockPinoFactory).toHaveBeenCalledWith({ name: 'cch-mla', level: 'debug' });
  });

  it('attaches the pretty transport only when pretty printing is enabled', () => {
    new LoggerService('cch-mla', 'info', true);

    expect(mockPinoFactory).toHaveBeenCalledWith(
      expect.objectContaining({ transport: { target: 'pino-pretty', options: { translateTime: 'SYS:standard' } } }),
    );
  });

  it('spreads the context object onto the merging argument on every level', () => {
    const logger = new LoggerService('cch-mla', 'info', false);

    logger.log('started', { serviceOperation: 'start' });
    logger.warn('slow', { serviceOperation: 'dispatch' });
    logger.debug('detail', { serviceOperation: 'classify' });

    expect(mockPinoInstance.info).toHaveBeenCalledWith({ serviceOperation: 'start' }, 'started');
    expect(mockPinoInstance.warn).toHaveBeenCalledWith({ serviceOperation: 'dispatch' }, 'slow');
    expect(mockPinoInstance.debug).toHaveBeenCalledWith({ serviceOperation: 'classify' }, 'detail');
  });

  /**
   * Phase 6 (`plan.md` §9): the whole point of `LogContext` carrying
   * `correlationId`/`eventType` alongside `serviceOperation` is that all
   * three land as their own indexed fields, not folded into the message
   * text - this is the one test that would fail if a future change reverted
   * to interpolating them instead.
   */
  it('carries correlationId and eventType as their own structured fields, not interpolated into the message', () => {
    const logger = new LoggerService('cch-mla', 'info', false);

    logger.log('Forwarded', { correlationId: 'corr-1', eventType: 'QUOTE', serviceOperation: 'ingestion.ppa-delivery' });

    expect(mockPinoInstance.info).toHaveBeenCalledWith(
      { correlationId: 'corr-1', eventType: 'QUOTE', serviceOperation: 'ingestion.ppa-delivery' },
      'Forwarded',
    );
  });

  it('omits every context field when none is given, rather than forcing serviceOperation: undefined onto every line', () => {
    const logger = new LoggerService('cch-mla', 'info', false);

    logger.log('no context here');

    expect(mockPinoInstance.info).toHaveBeenCalledWith({}, 'no context here');
  });

  it('preserves the cause when a message and a separate error are given', () => {
    const logger = new LoggerService('cch-mla', 'info', false);
    const cause = new Error('connection refused');

    logger.error('Kafka consumer failed to connect', cause, { serviceOperation: 'start' });

    expect(mockPinoInstance.error).toHaveBeenCalledWith({ serviceOperation: 'start', err: cause }, 'Kafka consumer failed to connect');
  });

  it('uses an Error passed as the message as both text and cause', () => {
    const logger = new LoggerService('cch-mla', 'info', false);
    const failure = new Error('handshake failed');

    logger.error(failure);

    expect(mockPinoInstance.error).toHaveBeenCalledWith({ err: failure }, 'handshake failed');
  });

  it('records a bare message with no cause', () => {
    const logger = new LoggerService('cch-mla', 'info', false);

    logger.error('something went wrong');

    expect(mockPinoInstance.error).toHaveBeenCalledWith({ err: undefined }, 'something went wrong');
  });
});
