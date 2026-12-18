-- public.account_balance 定義

-- Drop table

-- DROP TABLE public.account_balance;

CREATE TABLE public.account_balance (
	account_id varchar(64) NOT NULL,
	balance numeric(21, 2) DEFAULT 0 NOT NULL,
	CONSTRAINT account_balance_account_id_not_null NOT NULL account_id,
	CONSTRAINT account_balance_balance_not_null NOT NULL balance,
	CONSTRAINT account_balance_pkey PRIMARY KEY (account_id)
);


-- public.dead_letter 定義

-- Drop table

-- DROP TABLE public.dead_letter;

CREATE TABLE public.dead_letter (
	id bigserial NOT NULL,
	message_id varchar(64) NULL,
	msg_value text NULL,
	error_reason text NULL,
	created_at timestamptz DEFAULT now() NOT NULL,
	CONSTRAINT dead_letter_created_at_not_null NOT NULL created_at,
	CONSTRAINT dead_letter_id_not_null NOT NULL id,
	CONSTRAINT dead_letter_pkey PRIMARY KEY (id),
	CONSTRAINT uq_dead_letter_message_id UNIQUE (message_id)
);


-- public.processed_message 定義

-- Drop table

-- DROP TABLE public.processed_message;

CREATE TABLE public.processed_message (
	message_id varchar(64) NOT NULL,
	processed_at timestamptz DEFAULT now() NOT NULL,
	CONSTRAINT processed_message_message_id_not_null NOT NULL message_id,
	CONSTRAINT processed_message_pkey PRIMARY KEY (message_id),
	CONSTRAINT processed_message_processed_at_not_null NOT NULL processed_at,
	CONSTRAINT uq_processed_message_id UNIQUE (message_id)
);


-- public.transfer_ledger 定義

-- Drop table

-- DROP TABLE public.transfer_ledger;

CREATE TABLE public.transfer_ledger (
	id bigserial NOT NULL,
	message_id varchar(64) NOT NULL,
	account_id varchar(64) NOT NULL,
	amount numeric(21, 2) NOT NULL,
	created_at timestamptz DEFAULT now() NOT NULL,
	CONSTRAINT transfer_ledger_account_id_not_null NOT NULL account_id,
	CONSTRAINT transfer_ledger_amount_not_null NOT NULL amount,
	CONSTRAINT transfer_ledger_created_at_not_null NOT NULL created_at,
	CONSTRAINT transfer_ledger_id_not_null NOT NULL id,
	CONSTRAINT transfer_ledger_message_id_not_null NOT NULL message_id,
	CONSTRAINT transfer_ledger_pkey PRIMARY KEY (id),
	CONSTRAINT uq_transfer_ledger_message_id UNIQUE (message_id)
);