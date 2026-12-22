# Cloud basics

How this project's Azure account is set up, and what keeps it safe and cheap.

## The pieces

| Piece | Here | What it is |
| :--- | :--- | :--- |
| Tenant | Default Directory | The Microsoft Entra ID directory that holds identities and signs them in. |
| Subscription | Azure subscription 1 | The billing boundary: every resource's cost lands here. |
| Resource group | `rg-berka-lakehouse` | A folder for resources that live and die together. |
| Region | North Europe (Ireland) | Where the resources run; West Europe (Netherlands) is the fallback. |

## Controls

| Control | Setting | What it does, and doesn't do |
| :--- | :--- | :--- |
| Multifactor sign-in | Authenticator app or passkey | Azure requires it for the portal and the CLI. |
| Budget `berka-monthly` | EUR 30 a month; emails at EUR 10, 20 and 30 spent, and EUR 30 forecast | Warns; never stops anything. Costs arrive hours late. |
| Policy `eu-only-groups` and `eu-only-resources` | North Europe and West Europe only | Refuses resources and resource groups anywhere else. |
| Tags | `project`, `environment`, `cost-centre`, `data` | Say what a resource is for, and who pays. |
| `scripts/whats-running` | Run at the end of every Azure session | Lists everything left, and what it bills for while idle. |

## Who does what

Microsoft runs the buildings, the hardware and the services' software. I am responsible for
who can sign in, what each identity may do, where data is kept, what is left running, and the
bill. Turning something off is my job, not Azure's.
