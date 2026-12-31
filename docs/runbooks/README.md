# Runbooks

What to do, step by step, when operating the stack.

| Runbook                                      | When                                                      |
| -------------------------------------------- | --------------------------------------------------------- |
| [startup.md](startup.md)                     | First start, restart, upgrade, sizing for a machine       |
| [incident-response.md](incident-response.md) | An alert fired or something looks wrong                   |
| [dlq-replay.md](dlq-replay.md)               | Messages ended up in `content.dlq`                        |
| [rollback.md](rollback.md)                   | A new model, policy or release behaves worse than the old |

Commands run from the repository root and read `.env`. Those that delete data
say so.
