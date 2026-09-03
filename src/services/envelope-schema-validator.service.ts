// SPDX-License-Identifier: Apache-2.0
import Ajv, { type ErrorObject } from 'ajv';
import schema from '../interfaces/event-envelope.schema.json';
import type { EventEnvelope } from '../interfaces/event-envelope.interface';

/**
 * `plan.md` §6's "Envelope ajv schema enforcement, shared verbatim with
 * `ppa-stub`" checklist item. The schema file is the single shared contract
 * (`event-envelope.schema.json`'s own `$id` comment) - this compiles the
 * identical file `tools/ppa-stub/validator.ts` compiles, so a malformed
 * envelope is caught here, on the MLA side, before the network call Phase 5
 * will add, not only after PPA rejects it. Not a substitute for
 * `buildEnvelope`'s own completeness check (US-MLA-04): that check produces
 * a named, attributable reason per missing field; this is the defensive
 * backstop that proves the two never drift apart - MLA and `ppa-stub` (and,
 * eventually, the real PPA) validating the same bytes against the same
 * schema is the whole point of sharing the file rather than each side
 * re-deriving "what does a valid envelope look like" from prose.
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
