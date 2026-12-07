# PostgreSQL Version Check

Verifies that PostgreSQL databases are running a supported version. By default it warns below PostgreSQL 15 and fails below PostgreSQL 14. Both versions can be set, down to the minor version (see Configuration).

## What it checks

- PostgreSQL major and minor version, read from `server_version_num`
- WARN below `warn_below_version` (default 15)
- FAIL below `fail_below_version` (default 14)

## Why it matters

Running outdated PostgreSQL versions poses serious risks:
- **Security vulnerabilities**: Older versions lack critical security patches
- **Missing features**: Newer versions provide essential performance improvements
- **Support lifecycle**: Unsupported versions receive no bug fixes or updates
- **Infrastructure compatibility**: Modern tools and extensions require recent versions

PostgreSQL 15+ provides critical features for modern infrastructure:
- **Faster WAL decoding**: Improves CDC pipeline performance
- **Replication slots from replicas**: Enables high-availability architectures
- **Enhanced logical replication**: Supports IDENTITY REPLICA FULL for better data integrity
- **Performance improvements**: Query optimization and resource management
- **Better monitoring**: Improved observability and diagnostic tools

Staying on old versions leads to:
- Accumulating technical debt
- Increasingly difficult and risky upgrades
- Security compliance issues
- Performance degradation compared to modern versions

## Configuration

| Key | Description | Default |
|-----|-------------|---------|
| `warn_below_version` | Version below which the check is WARN | `15` |
| `fail_below_version` | Version below which the check is FAIL | `14` |

Each value is a major version such as `15` or a major and minor version such as `18.6`. `warn_below_version` must not be lower than `fail_below_version`. Other values are an error. Quote a version with a minor part, so YAML keeps it as text.

```yaml
pg-version:
  warn_below_version: "18.6"
  fail_below_version: "18.6"
```

## How to Fix

### For `pg-version`

Upgrade PostgreSQL using your preferred upgrade strategy:

1. **Review**: Check the [PostgreSQL release notes](https://www.postgresql.org/docs/release/) for your target version

2. **Upgrade options**:
   - **pg_upgrade**: In-place major version upgrade (requires downtime)
   - **Logical replication**: Set up replication to a new version instance for zero-downtime migration
   - **Managed service tools**: Use your cloud provider's upgrade tooling (e.g., AWS RDS, GCP Cloud SQL)

3. **Monitor** application behavior after upgrade

### Pre-Upgrade Checklist

Before upgrading:
- [ ] Review [PostgreSQL release notes](https://www.postgresql.org/docs/release/) for your versions
- [ ] Check application compatibility with PG15/16/17/18
- [ ] Review extension compatibility (PostGIS, pgvector, etc.)
- [ ] Verify replication setup will work with new version
- [ ] Plan maintenance window (even for zero-downtime upgrades)
- [ ] Prepare rollback plan
- [ ] Remove unnecessary replicas
- [ ] Use the opportunity to change instance size/family

### Post-Upgrade Steps

After upgrading:
1. Verify application functionality
2. Monitor query performance for regressions
3. Check replication lag and slot health

## References

- [PostgreSQL Versioning Policy](https://www.postgresql.org/support/versioning/)
- [PostgreSQL Release Notes](https://www.postgresql.org/docs/release/)
- [pg_upgrade Documentation](https://www.postgresql.org/docs/current/pgupgrade.html)
