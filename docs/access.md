# Access

Who can do what to this project's data in Azure, and why. Nothing here uses a key or a
password in a file: every identity signs in through Microsoft Entra ID, and Azure roles decide
what it may do.

## Where the data is

| Resource | In | What it holds |
| :--- | :--- | :--- |
| Storage account `stberka<suffix>` | `rg-berka-lakehouse`, North Europe | ADLS Gen2, with a hierarchical namespace. |
| Container `landing` | that account | Berka's raw files, unchanged, in `berka/raw/`. |
| Container `lakehouse` | that account | Empty for now; Lab 10's catalog keeps its tables here. |
| Key vault `kv-berka-<suffix>` | `rg-berka-lakehouse`, North Europe | `demo-api-token`, a made-up secret. |

The real names are in `.env`, as `AZ_STORAGE_ACCOUNT` and `AZ_KEY_VAULT`.

## Two kinds of permission

Azure checks two things separately. The **control plane** is managing a resource: creating
it, changing its settings, deleting it. The **data plane** is what's inside: files and
secrets. Owning the subscription gives the first, never the second.

## Who has what

| Who | Kind | Role | Scope | Why |
| :--- | :--- | :--- | :--- | :--- |
| Me | user | Owner | the subscription | I set the account up. |
| Me | user | Storage Blob Data Contributor | the storage account | To upload and check the raw files. |
| Me | user | Key Vault Secrets Officer | the key vault | To set the made-up secret. |

Lab 10 adds one more: the Databricks Access Connector, a managed identity, with Storage Blob
Data Contributor on the storage account, so Unity Catalog can read and write it.

## Rules

- **No keys.** Shared-key access is turned off on the storage account, so its account keys
  and any SAS token signed with them are refused. Every request signs in through Entra ID.
- **Least privilege.** Data roles are given on one resource, not on the subscription.
- **Roles, not ACLs.** Containers are made through the control plane, so no person owns their
  top folder through an access control list. Every grant shows in `az role assignment list`.
- **Software uses managed identities.** Azure keeps their credentials; nobody sees them.
  A service principal with a client secret is a password in a file, so this project has none.
- **Secrets live in Key Vault.** Code reads them by name, signed in as itself, and never
  prints them.
- **In a bank,** roles go to groups, not people, so an access review asks "who is in this
  group?" rather than reading every assignment.

## Check it

    az role assignment list --scope <the resource's ID> --output table
