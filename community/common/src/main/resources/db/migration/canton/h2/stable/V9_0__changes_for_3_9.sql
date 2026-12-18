-- Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
-- SPDX-License-Identifier: Apache-2.0

alter table par_traffic_enforcement_correlations add column reserved_cost bigint not null default 0;
-- NULL on rows without an account and on rows from before 3.9, which we read as expired at insert
alter table par_traffic_enforcement_correlations add column expires_at bigint;
-- Rows from before 3.9 get a random id to avoid the nullable field
alter table par_traffic_enforcement_correlations
add column registration_id varchar default cast(random_uuid() as varchar) not null;

create index idx_traffic_correlation_account_expiry
on par_traffic_enforcement_correlations (account_id, expires_at);

create table par_traffic_enforcement_routing_budgets
(
  budget_id varchar not null primary key,
  account_id varchar not null,
  remaining bigint not null check (remaining >= 0),
  created_at bigint not null,
  expires_at bigint not null
);

create index idx_traffic_routing_budget_account_expiry
on par_traffic_enforcement_routing_budgets (account_id, expires_at);
