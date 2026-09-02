// SPDX-License-Identifier: Apache-2.0
import Ajv, { type ErrorObject } from 'ajv';
// Imported directly, not duplicated: ppa-stub lives inside this same
// repository, so there is no MLA<->PPA trust boundary to protect by copying
// the schema (engineering-rules.md §2.2; continue - before harness.md §3).
import schema from '../../src/interfaces/event-envelope.schema.json';

const ajv = new Ajv({ allErrors: true, strict: true });
const validateEnvelope = ajv.compile(schema);

export interface ValidationResult {
  valid: boolean;
  errors?: ErrorObject[];
}

export function validate(body: unknown): ValidationResult {
  const valid = validateEnvelope(body);
  return valid ? { valid: true } : { valid: false, errors: validateEnvelope.errors ?? [] };
}
