// SPDX-License-Identifier: Apache-2.0
import Ajv, { type ErrorObject } from 'ajv';
import schema from '../interfaces/event-envelope.schema.json';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';

/**
 * Compiles the identical schema file `tools/ppa-stub/validator.ts` compiles -
 * a malformed envelope is caught here, on the MLA side, not only after PPA
 * rejects it. Not a substitute for `buildEnvelope`'s own completeness
 * check (that produces a named, attributable reason per missing field);
 * this is the defensive backstop proving the two never drift apart.
 */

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
