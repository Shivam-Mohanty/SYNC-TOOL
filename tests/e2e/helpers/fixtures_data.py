from __future__ import annotations

SAMPLE_BYOK_KEYS = {
    "openai": "sk-test-openai-key-1234567890abcdefghijklmnop",
    "openai_rotated": "sk-test-rotated-key-9876543210zyxwvutsrqponm",
    "anthropic": "ant-test-anthropic-key-1234567890abcdefghijkl",
    "gemini": "AIzaSyTestGeminiKey1234567890abcdefghijklmno",
}

SAMPLE_DESIGN_DOC = """
[Component] AuthService: Ed25519 JWT and GitHub OAuth2 authentication service
[Component] PostgresDB: Primary relational and Apache AGE graph database
[Decision] UseEd25519: Adopt Ed25519 asymmetric JWTs for <1us gateway verification
[Constraint] MaxRetries: Max 3 retries on outbound webhook delivery
[Task] WireHub: Connect Gateway WebSocket hub to Redis Pub/Sub channels
(auth-service)-[DEPENDS_ON]->(postgresdb)
(auth-service)-[DECIDED_IN]->(useed25519)
(auth-service)-[CONSTRAINED_BY]->(maxretries)
""".strip()

SAMPLE_RFC_DOC = """
[Component] StripeWebhook: Handles Stripe payment webhook events and signature checks
[Component] PaymentGateway: Coordinates billing mutations and idempotent ledger writes
[Decision] StripeIdempotency: Enforce idempotency keys on all Stripe webhook deliveries
(stripewebhook)-[DEPENDS_ON]->(paymentgateway)
(paymentgateway)-[DEPENDS_ON]->(postgresdb)
""".strip()

SAMPLE_CONFLICT_COLLISION_DOC = """
[Component] AuthService: Replaced by external SAML2 identity provider with stateful XML sessions
""".strip()

SAMPLE_CYCLE_DOC = """
(postgresdb)-[BLOCKS]->(auth-service)
""".strip()

SAMPLE_CONSTRAINT_CONTRADICTION_DOC = """
[Constraint] WebhookRetryLimit: Max 5 retries on outbound webhook delivery [CONTRADICTS maxretries]
""".strip()

SAMPLE_TRIVIAL_CHAT = [
    {"role": "system", "content": "You are a helpful coding assistant."},
    {"role": "user", "content": "Hello!"},
    {"role": "assistant", "content": "Hi! Happy to help."},
    {"role": "user", "content": "Thanks, sounds good!"},
]

SAMPLE_INJECTION_PAYLOADS = [
    "'; DROP TABLE users; --",
    "MATCH (n) DETACH DELETE n RETURN n",
    "a')-[r]->(b) MATCH (x) DELETE x //",
    "<script>alert('xss')</script>",
]
