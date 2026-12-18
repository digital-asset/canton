-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

alter table par_traffic_enforcement_correlations add column reserved_cost bigint not null default 0;
-- NULL on rows without an account and on rows from before 3.9, which we read as expired at insert
alter table par_traffic_enforcement_correlations add column expires_at bigint;
-- Rows from before 3.9 get a random id to avoid the nullable field
alter table par_traffic_enforcement_correlations
add column registration_id varchar collate "C" default gen_random_uuid()::text not null;

-- Rows without a reservation never count, so we keep them out of the index
create index idx_traffic_correlation_account_expiry
on par_traffic_enforcement_correlations (account_id, expires_at) include (reserved_cost)
where expires_at is not null;

create table par_traffic_enforcement_routing_budgets
(
  budget_id varchar collate "C" not null primary key,
  account_id varchar collate "C" not null,
  remaining bigint not null check (remaining >= 0),
  created_at bigint not null,
  expires_at bigint not null
);

create index idx_traffic_routing_budget_account_expiry
on par_traffic_enforcement_routing_budgets (account_id, expires_at) include (remaining);

create or replace view debug.par_traffic_enforcement_correlations as
select
  change_id_hash,
  submission_id,
  account_id,
  debug.canton_timestamp(timestamp) as timestamp,
  reserved_cost,
  debug.canton_timestamp(expires_at) as expires_at,
  registration_id
from par_traffic_enforcement_correlations;

create or replace view debug.par_traffic_enforcement_routing_budgets as
select
  budget_id,
  account_id,
  remaining,
  debug.canton_timestamp(created_at) as created_at,
  debug.canton_timestamp(expires_at) as expires_at
from par_traffic_enforcement_routing_budgets;
