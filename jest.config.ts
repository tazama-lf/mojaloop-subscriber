// SPDX-License-Identifier: Apache-2.0
import type { Config } from '@jest/types';

const COVERAGE_FLOOR = 96;

const config: Config.InitialOptions = {
  clearMocks: true,
  collectCoverage: true,
  /**
   * Every source file counts, whether or not a test happens to load it.
   * Without this the v8 provider reports only files the suite imported, so a
   * file with no tests at all is invisible to the threshold rather than failing
   * it - which would make the gate below unenforceable in exactly the case it
   * exists for (engineering-rules.md N8).
   */
  collectCoverageFrom: ['src/**/*.ts'],
  coverageDirectory: '<rootDir>/coverage/',
  coveragePathIgnorePatterns: ['/node_modules/', './src/interfaces', './__tests__', './src/index.ts', './jest.config.ts'],
  coverageProvider: 'v8',
  /**
   * The stated standard is *above* 95% (engineering-rules.md §10.1, N8), so the
   * gate sits one point higher and exactly 95.0% fails. It lives here rather
   * than only in CI so the suite fails locally at the same bar CI enforces.
   */
  coverageThreshold: {
    global: {
      branches: COVERAGE_FLOOR,
      functions: COVERAGE_FLOOR,
      lines: COVERAGE_FLOOR,
      statements: COVERAGE_FLOOR,
    },
  },
  errorOnDeprecated: false,
  preset: 'ts-jest',
  testEnvironment: 'node',
  testMatch: ['**/__tests__/**/*.test.ts'],
  verbose: true,
};

export default config;
