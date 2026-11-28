-- Allow 'offer_unavailable' and 'spend_cap_reached' in
-- launches.termination_reason.
--
-- offer_unavailable: the provider create failed because every offer tried
-- was gone, so no rental existed; a market race, not an infrastructure
-- failure (spec OfferRaceDoesNotTripCircuitBreaker).
--
-- spend_cap_reached: the reconciler's spend-cap rule already writes this
-- reason, but it was never added to the CHECK, so that status write failed.
--
-- Same writable_schema REPLACE on the IN(...) anchor as 00047.

-- +goose Up
-- +goose StatementBegin
PRAGMA writable_schema = ON;
UPDATE sqlite_schema
   SET sql = REPLACE(
       sql,
       '''account_credit_exhausted'', ''invalid_request''))',
       '''account_credit_exhausted'', ''invalid_request'', ''offer_unavailable'', ''spend_cap_reached''))'
   )
 WHERE type = 'table' AND name = 'launches';
PRAGMA writable_schema = RESET;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
PRAGMA writable_schema = ON;
UPDATE sqlite_schema
   SET sql = REPLACE(
       sql,
       '''account_credit_exhausted'', ''invalid_request'', ''offer_unavailable'', ''spend_cap_reached''))',
       '''account_credit_exhausted'', ''invalid_request''))'
   )
 WHERE type = 'table' AND name = 'launches';
PRAGMA writable_schema = RESET;
-- +goose StatementEnd
