# ADR 0003: Tenant identity

Status: accepted

The reference reads the tenant from `X-Tenant-ID` and validates its format (`^[a-z0-9][a-z0-9-]{0,62}$`). Every access is scoped by it:

- S3 keys: `tenants/<tenantID>/invoices/<invoiceID>/<file>`
- Durable aggregate: `TENANT#<tenantID>#INVOICE#<invoiceID>`
- Listing and totals partitions: `TENANT#<tenantID>…`
- Event payload and headers: `tenant_id`

Another tenant's invoice is indistinguishable from a missing one (404), and a worker delivery for it is a permanent failure.

**Production.** The CloudFormation template uses an HTTP API Gateway JWT authorizer with issuer, audience and scope checks. It overwrites `X-Tenant-ID` using the validated `tenant_id` claim. The trusted token issuer must derive this claim from tenant membership. The internal load balancer accepts traffic from the gateway VPC link, and API tasks accept inbound traffic from that load balancer. The application rejects missing or malformed tenant IDs. Verify in staging that a conflicting client header cannot override the token, and that a token with no tenant claim is rejected.
