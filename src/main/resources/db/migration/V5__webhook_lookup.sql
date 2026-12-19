CREATE INDEX webhook_pending_object ON webhook_inbox(provider, account, environment, object_id, state)
    WHERE state IN ('READY', 'RETRY', 'IN_PROGRESS');
