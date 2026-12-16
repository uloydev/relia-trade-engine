-- docs/22: engine IDs are shard-local; UUID mappings are provisioned by the control plane.
BEGIN;

CREATE TABLE public.tenants (
    id uuid PRIMARY KEY,
    engine_tenant_id bigint NOT NULL UNIQUE CHECK (engine_tenant_id BETWEEN 0 AND 4294967295),
    code text NOT NULL UNIQUE,
    name text NOT NULL,
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended', 'archived')),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE public.client_groups (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES public.tenants(id),
    name text NOT NULL,
    leverage integer NOT NULL CHECK (leverage > 0),
    margin_model text NOT NULL DEFAULT 'fixed' CHECK (margin_model IN ('fixed', 'tiered', 'spread')),
    spread_markup_bps integer NOT NULL DEFAULT 0 CHECK (spread_markup_bps >= 0),
    commission jsonb NOT NULL DEFAULT '{}'::jsonb,
    swap_profile jsonb NOT NULL DEFAULT '{}'::jsonb,
    execution_profile text NOT NULL DEFAULT 'instant',
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, name),
    UNIQUE (tenant_id, id)
);

CREATE TABLE public.users (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES public.tenants(id),
    login text NOT NULL,
    password_hash text NOT NULL,
    role text NOT NULL CHECK (role IN ('client', 'investor', 'dealer', 'manager', 'tenant_admin')),
    totp_secret text,
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'locked', 'disabled')),
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, login),
    UNIQUE (tenant_id, id)
);

CREATE TABLE public.accounts (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES public.tenants(id),
    group_id uuid NOT NULL,
    user_id uuid,
    currency char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    money_scale smallint NOT NULL DEFAULT 2 CHECK (money_scale BETWEEN 0 AND 8),
    leverage integer NOT NULL CHECK (leverage > 0),
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'margin_call', 'stop_out', 'suspended', 'closed')),
    balance_minor bigint NOT NULL DEFAULT 0,
    credit_minor bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    FOREIGN KEY (tenant_id, group_id) REFERENCES public.client_groups(tenant_id, id),
    FOREIGN KEY (tenant_id, user_id) REFERENCES public.users(tenant_id, id)
);

CREATE TABLE public.account_engine_map (
    account_id uuid PRIMARY KEY REFERENCES public.accounts(id),
    shard_id bigint NOT NULL CHECK (shard_id BETWEEN 0 AND 4294967295),
    engine_account_id bigint NOT NULL,
    UNIQUE (shard_id, engine_account_id)
);

CREATE FUNCTION public.projection_account(p_shard bigint, p_account bigint, p_tenant bigint, p_currency text)
RETURNS TABLE (tenant_id uuid, account_id uuid, currency char(3))
LANGUAGE plpgsql STABLE SECURITY INVOKER SET search_path = '' AS $$
BEGIN
    RETURN QUERY SELECT a.tenant_id, a.id, a.currency
      FROM public.account_engine_map m
      JOIN public.accounts a ON a.id = m.account_id
      JOIN public.tenants t ON t.id = a.tenant_id
     WHERE m.shard_id = p_shard AND m.engine_account_id = p_account
       AND t.engine_tenant_id = p_tenant AND a.currency = p_currency::char(3)
       AND a.money_scale = 2;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'unmapped projection identity (shard %, account %, tenant %)', p_shard, p_account, p_tenant;
    END IF;
END;
$$;
REVOKE EXECUTE ON FUNCTION public.projection_account(bigint, bigint, bigint, text) FROM PUBLIC;

CREATE TABLE public.orders (
    shard_id bigint NOT NULL,
    order_id bigint NOT NULL,
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    symbol_id bigint NOT NULL,
    client_order_id text NOT NULL,
    side text NOT NULL CHECK (side IN ('buy', 'sell')),
    order_type text NOT NULL CHECK (order_type IN ('market', 'limit', 'stop', 'stop_limit')),
    qty_minor bigint NOT NULL CHECK (qty_minor > 0),
    limit_price_minor bigint,
    stop_price_minor bigint,
    state text NOT NULL CHECK (state IN ('received', 'validated', 'accepted', 'pending', 'active',
        'partially_filled', 'filled', 'cancelled', 'expired', 'rejected')),
    filled_qty_minor bigint NOT NULL DEFAULT 0 CHECK (filled_qty_minor BETWEEN 0 AND qty_minor),
    avg_fill_price_minor bigint,
    reject_reason text,
    created_seq bigint,
    updated_seq bigint,
    as_of_seq bigint NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (shard_id, order_id),
    UNIQUE (account_id, client_order_id)
);
CREATE INDEX orders_by_account_state ON public.orders (tenant_id, account_id, state);
CREATE INDEX orders_by_symbol_seq ON public.orders (shard_id, symbol_id, created_seq);

CREATE TABLE public.deals (
    shard_id bigint NOT NULL,
    deal_id bigint NOT NULL,
    order_id bigint,
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    symbol_id bigint NOT NULL,
    side text NOT NULL CHECK (side IN ('buy', 'sell')),
    qty_minor bigint NOT NULL CHECK (qty_minor > 0),
    price_minor bigint NOT NULL,
    commission_minor bigint NOT NULL,
    realized_pnl_minor bigint NOT NULL,
    executed_seq bigint,
    executed_at timestamptz NOT NULL,
    PRIMARY KEY (shard_id, deal_id)
);
CREATE INDEX deals_by_account ON public.deals (tenant_id, account_id, deal_id);

CREATE TABLE public.positions (
    shard_id bigint NOT NULL,
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    symbol_id bigint NOT NULL,
    qty_minor bigint NOT NULL CHECK (qty_minor <> 0),
    entry_price_minor bigint NOT NULL,
    unrealized_pnl_minor bigint NOT NULL,
    updated_seq bigint,
    updated_at timestamptz,
    as_of_seq bigint NOT NULL,
    PRIMARY KEY (shard_id, account_id, symbol_id)
);
CREATE INDEX positions_by_account ON public.positions (tenant_id, account_id);

CREATE TABLE public.ledger_entries (
    shard_id bigint NOT NULL,
    ledger_id bigint NOT NULL,
    txn_id uuid NOT NULL,
    posting_index integer NOT NULL CHECK (posting_index >= 0),
    tenant_id uuid NOT NULL,
    account_id uuid NOT NULL,
    entry_type text NOT NULL CHECK (entry_type IN ('deposit', 'withdrawal', 'adjustment', 'commission',
        'swap', 'realized_pnl', 'nbp_writeoff', 'ib_rebate', 'chargeback', 'subscription')),
    ledger_account text NOT NULL CHECK (ledger_account IN ('client_cash', 'client_credit', 'realized_pnl',
        'commission', 'swap', 'adjustment', 'nbp_writeoff', 'ib_rebate', 'external')),
    currency char(3) NOT NULL CHECK (currency ~ '^[A-Z]{3}$'),
    debit_minor bigint NOT NULL CHECK (debit_minor >= 0),
    credit_minor bigint NOT NULL CHECK (credit_minor >= 0),
    idempotency_key text NOT NULL,
    engine_seq bigint NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (shard_id, ledger_id),
    UNIQUE (shard_id, txn_id, posting_index),
    CHECK ((debit_minor = 0) <> (credit_minor = 0))
);
CREATE INDEX ledger_by_account_seq ON public.ledger_entries (tenant_id, account_id, engine_seq);
REVOKE UPDATE, DELETE ON public.ledger_entries, public.deals FROM PUBLIC;

CREATE TABLE public.projection_state (
    projection text PRIMARY KEY,
    last_seq bigint NOT NULL CHECK (last_seq >= 0),
    updated_at timestamptz NOT NULL DEFAULT statement_timestamp()
);

-- No policies/grants for client roles until the control-plane gateway is provisioned.
ALTER TABLE public.tenants ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.client_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.accounts ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.account_engine_map ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.orders ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.deals ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.positions ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.ledger_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.projection_state ENABLE ROW LEVEL SECURITY;

COMMIT;
