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

  it('carries the service operation on every level', () => {
    const logger = new LoggerService('cch-mla', 'info', false);

    logger.log('started', 'start');
    logger.warn('slow', 'dispatch');
    logger.debug('detail', 'classify');

    expect(mockPinoInstance.info).toHaveBeenCalledWith({ serviceOperation: 'start' }, 'started');
    expect(mockPinoInstance.warn).toHaveBeenCalledWith({ serviceOperation: 'dispatch' }, 'slow');
    expect(mockPinoInstance.debug).toHaveBeenCalledWith({ serviceOperation: 'classify' }, 'detail');
  });

  it('preserves the cause when a message and a separate error are given', () => {
    const logger = new LoggerService('cch-mla', 'info', false);
    const cause = new Error('connection refused');

    logger.error('Kafka consumer failed to connect', cause, 'start');

    expect(mockPinoInstance.error).toHaveBeenCalledWith({ err: cause, serviceOperation: 'start' }, 'Kafka consumer failed to connect');
  });

  it('uses an Error passed as the message as both text and cause', () => {
    const logger = new LoggerService('cch-mla', 'info', false);
    const failure = new Error('handshake failed');

    logger.error(failure);

    expect(mockPinoInstance.error).toHaveBeenCalledWith({ err: failure, serviceOperation: undefined }, 'handshake failed');
  });

  it('records a bare message with no cause', () => {
    const logger = new LoggerService('cch-mla', 'info', false);

    logger.error('something went wrong');

    expect(mockPinoInstance.error).toHaveBeenCalledWith({ err: undefined, serviceOperation: undefined }, 'something went wrong');
  });
});
