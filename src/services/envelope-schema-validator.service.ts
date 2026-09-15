// SPDX-License-Identifier: Apache-2.0
import Ajv, { type ErrorObject } from 'ajv';
import schema from '../interfaces/event-envelope.schema.json';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';

/** Compiles the same schema file `tools/ppa-stub/validator.ts` does, so a malformed envelope is caught here, not only after PPA rejects it. */

const ajv = new Ajv({ allErrors: true, strict: true });
const validateEnvelope = ajv.compile(schema);

export interface SchemaValidationResult {
  readonly valid: boolean;
  readonly errors?: ErrorObject[];
}

export const validateEnvelopeSchema = (envelope: EventEnvelope): SchemaValidationResult => {
  const valid = validateEnvelope(envelope);
  return valid ? { valid: true } : { valid: false, errors: validateEnvelope.errors ?? [] };
};
