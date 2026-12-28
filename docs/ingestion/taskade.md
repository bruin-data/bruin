# Taskade

[Taskade](https://www.taskade.com/) is an AI-native workspace for projects, tasks, and AI agents.

Bruin supports Taskade as a source for [Ingestr assets](/assets/ingestr), and you can use it to ingest workspaces, folders, projects, and tasks into your data platform.

## Configuration

### Step 1: Add a connection to the .bruin.yml file

```yaml
connections:
    taskade:
        - name: "taskade"
          api_key: "your_personal_access_token"
```

- `api_key` (required): A Taskade personal access token. Create one in Taskade under **Settings > API**. Bruin reads every workspace, folder, project, and task the token's owner can see.

### Step 2: Create an asset file for data ingestion

Create a YAML file (e.g. taskade_ingestion.yml) inside the assets folder:

```yaml
name: public.taskade_tasks
type: ingestr

parameters:
  source_connection: taskade
  source_table: 'tasks'

  destination: postgres
```

- `name`: The name of the asset.
- `type`: Set to `ingestr`.
- `source_connection`: The name of the Taskade connection defined in `.bruin.yml`.
- `source_table`: One of the tables below.
- `destination`: The destination platform/type, for example `postgres`.

### Step 3: [Run](/commands/run) asset to ingest data

```bash
bruin run assets/taskade_ingestion.yml
```

## Available Source Tables

| Table | Primary Key | Incremental Key | Incremental Strategy | Details |
| ----- | ----------- | --------------- | -------------------- | ------- |
| `workspaces` | `id` | - | replace | Workspaces of the token owner |
| `folders` | `id` | - | replace | Folders of each workspace, with `workspaceId` |
| `projects` | `id` | - | replace | Projects of each workspace and folder, with `workspaceId` and `folderId` |
| `tasks` | `projectId`, `id` | - | replace | Tasks of each project, completed ones included; `parentId` links a subtask to its parent |

## Incremental behavior and limitations

- The Taskade API has no change timestamps, so each run reloads the whole table.
- Archived projects and their tasks stay in the tables, since the API doesn't mark a project as archived.
