# Kafka AI 🤖

An AI-powered CLI for Apache Kafka that lets you interact with your Kafka clusters using natural language.

## Features

- 🗣️ **Natural Language Interface**: Ask questions in plain English instead of remembering complex Kafka commands
- 🔍 **Topic Management**: List, create, describe, and delete topics
- 📨 **Message Operations**: Produce and consume messages with simple commands
- 👥 **Consumer Group Monitoring**: Check consumer group status and lag
- 🔧 **Multiple Cluster Support**: Manage multiple Kafka clusters
- 🎨 **Beautiful Output**: Rich terminal UI with tables and formatted displays
- 🛡️ **Safety First**: Confirmation prompts for destructive operations

## Installation

### Prerequisites

- Python 3.9 or higher
- An Anthropic API key (get one at [console.anthropic.com](https://console.anthropic.com))
- Access to a Kafka cluster

### Install with Poetry

```bash
cd kafka-ai
poetry install
```

### Set up your API key

Create a `.env` file in the project directory:

```bash
echo "ANTHROPIC_API_KEY=your_api_key_here" > .env
```

Or export it as an environment variable:

```bash
export ANTHROPIC_API_KEY=your_api_key_here
```

## Quick Start

### 1. Add a Kafka cluster

```bash
poetry run kafka-ai config add \
  --name local \
  --bootstrap-servers localhost:9092
```

For secure clusters:

```bash
poetry run kafka-ai config add \
  --name production \
  --bootstrap-servers kafka.example.com:9093 \
  --security-protocol SASL_SSL \
  --sasl-mechanism PLAIN \
  --sasl-username your_username \
  --sasl-password your_password
```

### 2. Start asking questions!

```bash
# List all topics
poetry run kafka-ai ask "show me all topics"

# Create a new topic
poetry run kafka-ai ask "create a topic called user-events with 5 partitions"

# Read messages
poetry run kafka-ai ask "show me the last 10 messages from user-events"

# Check consumer group lag
poetry run kafka-ai ask "what's the lag for consumer group analytics-consumer"

# Send a test message
poetry run kafka-ai ask "send a test message to user-events with value hello world"

# Filter topics
poetry run kafka-ai ask "show me all topics starting with user"

# Add more partitions
poetry run kafka-ai ask "add 5 more partitions to user-events"
```

## Usage Examples

### Topic Operations

```bash
# List topics
poetry run kafka-ai ask "list all topics"
poetry run kafka-ai ask "show me topics matching pattern user-*"

# Describe a topic
poetry run kafka-ai ask "tell me about topic user-events"
poetry run kafka-ai ask "what's the configuration for payments-topic"

# Create topic
poetry run kafka-ai ask "create topic orders with 10 partitions and replication factor 3"

# Delete topic (requires confirmation)
poetry run kafka-ai ask "delete topic test-topic"
poetry run kafka-ai ask "delete topic test-topic" --yes  # Skip confirmation
```

### Message Operations

```bash
# Consume messages
poetry run kafka-ai ask "show me the last 20 messages from user-events"
poetry run kafka-ai ask "read messages from payments starting from the beginning"

# Produce messages
poetry run kafka-ai ask "send message 'order completed' to orders topic"
poetry run kafka-ai ask "produce message with key user123 and value test to events"
```

### Consumer Group Operations

```bash
# List consumer groups
poetry run kafka-ai ask "show me all consumer groups"

# Describe consumer group
poetry run kafka-ai ask "tell me about consumer group analytics"

# Check lag
poetry run kafka-ai ask "what's the lag on my analytics consumer group"
poetry run kafka-ai ask "show lag for consumer group stream-processor"
```

## Configuration

### Managing Clusters

```bash
# List configured clusters
poetry run kafka-ai config list

# Set default cluster
poetry run kafka-ai config set-default production

# Remove a cluster
poetry run kafka-ai config remove old-cluster

# Use a specific cluster (instead of default)
poetry run kafka-ai ask "list topics" --cluster production
```

### Configuration File

Configurations are stored in `~/.kafka-ai/config.yaml`:

```yaml
clusters:
  local:
    bootstrap_servers: localhost:9092
    security_protocol: PLAINTEXT
  production:
    bootstrap_servers: kafka.example.com:9093
    security_protocol: SASL_SSL
    sasl_mechanism: PLAIN
    sasl_username: user
    sasl_password: pass
default_cluster: local
```

## How It Works

1. **Natural Language Processing**: Your query is sent to Claude (Anthropic's AI) which understands your intent and extracts parameters
2. **Operation Translation**: Claude converts your request into a structured Kafka operation with appropriate parameters
3. **Execution**: The operation is executed against your Kafka cluster using the confluent-kafka Python client
4. **Results Display**: Results are formatted and displayed in a beautiful, easy-to-read format

## Supported Operations

| Operation | Description | Example |
|-----------|-------------|---------|
| `list_topics` | List all topics | "show me all topics" |
| `describe_topic` | Get topic details | "describe user-events topic" |
| `create_topic` | Create a new topic | "create topic orders with 5 partitions" |
| `delete_topic` | Delete a topic | "delete topic test" |
| `add_partitions` | Increase partitions | "add 3 partitions to orders" |
| `produce_message` | Send a message | "send hello to test-topic" |
| `consume_messages` | Read messages | "show last 10 messages from orders" |
| `list_consumer_groups` | List consumer groups | "list all consumer groups" |
| `describe_consumer_group` | Get group details | "describe consumer group analytics" |
| `get_consumer_group_lag` | Check consumer lag | "show lag for analytics group" |

## Development

### Running Tests

```bash
poetry run pytest
```

### Code Formatting

```bash
poetry run black kafka_ai/
poetry run ruff check kafka_ai/
```

## Troubleshooting

### "ANTHROPIC_API_KEY environment variable not set"

Make sure you've set your API key either in a `.env` file or as an environment variable.

### "No cluster configured"

Add a cluster using `poetry run kafka-ai config add` before running queries.

### Connection errors

- Verify your bootstrap servers are correct
- Check if your Kafka cluster is running
- For secure clusters, verify your security credentials

## Roadmap

- [ ] Support for Schema Registry and Avro/Protobuf messages
- [ ] Interactive mode with conversation history
- [ ] Support for Kafka Streams operations
- [ ] Offset management (reset, seek)
- [ ] ACL management
- [ ] Kafka Connect integration
- [ ] Export/import configurations
- [ ] Bash/Zsh completion

## Contributing

Contributions are welcome! Feel free to open issues or submit pull requests.

## License

MIT

## Acknowledgments

Built with:
- [Click](https://click.palletsprojects.com/) - CLI framework
- [Rich](https://rich.readthedocs.io/) - Beautiful terminal output
- [Confluent Kafka Python](https://github.com/confluentinc/confluent-kafka-python) - Kafka client
- [Anthropic Claude](https://www.anthropic.com/) - AI engine
