# ADR 0003: Tenant identity

Status: accepted for the reference; production needs a verified token

The reference reads the tenant from `X-Tenant-ID` and validates its format (`^[a-z0-9][a-z0-9-]{0,62}$`). Every access is scoped by it:

- S3 keys: `tenants/<tenantID>/invoices/<invoiceID>/<file>`
- Durable aggregate: `TENANT#<tenantID>#INVOICE#<invoiceID>`
- Listing and totals partitions: `TENANT#<tenantID>…`
- Event payload and headers: `tenant_id`

Another tenant's invoice is indistinguishable from a missing one (404), and a worker delivery for it is a permanent failure.

**Production.** The tenant must come from a verified identity, never from a client header. Verify a JWT at API Gateway (JWT authorizer) or in middleware (issuer, audience, signature from JWKS, expiry). Then take the tenant from a dedicated claim, for example `custom:tenant_id`, and drop any incoming `X-Tenant-ID`. The middleware places the tenant in the request context in the same way, so handlers do not change.
