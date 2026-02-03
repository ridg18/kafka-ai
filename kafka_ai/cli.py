"""Main CLI interface for Kafka AI."""
import click
import json
import os
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.json import JSON
from dotenv import load_dotenv

from kafka_ai.config import ConfigManager, KafkaClusterConfig, AIProvider
from kafka_ai.kafka_client import KafkaClientWrapper
from kafka_ai.ai_engine import create_ai_engine, BaseAIEngine

# Load environment variables
load_dotenv()

console = Console()


@click.group()
@click.pass_context
def cli(ctx):
    """Kafka AI - Natural language interface for Apache Kafka."""
    ctx.ensure_object(dict)
    ctx.obj['config_manager'] = ConfigManager()


@cli.group()
def config():
    """Manage Kafka cluster configurations."""
    pass


@config.command('add')
@click.option('--name', required=True, help='Cluster name')
@click.option('--bootstrap-servers', required=True, help='Kafka bootstrap servers')
@click.option('--security-protocol', default='PLAINTEXT', help='Security protocol')
@click.option('--sasl-mechanism', help='SASL mechanism')
@click.option('--sasl-username', help='SASL username')
@click.option('--sasl-password', help='SASL password')
@click.option('--schema-registry', help='Schema Registry URL')
@click.pass_context
def add_cluster(ctx, name, bootstrap_servers, security_protocol, 
                sasl_mechanism, sasl_username, sasl_password, schema_registry):
    """Add a new Kafka cluster configuration."""
    config_manager = ctx.obj['config_manager']
    
    cluster_config = KafkaClusterConfig(
        name=name,
        bootstrap_servers=bootstrap_servers,
        security_protocol=security_protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=sasl_username,
        sasl_password=sasl_password,
        schema_registry_url=schema_registry
    )
    
    config_manager.add_cluster(cluster_config)
    console.print(f"[green]✓[/green] Added cluster '{name}'")


@config.command('list')
@click.pass_context
def list_clusters(ctx):
    """List all configured clusters."""
    config_manager = ctx.obj['config_manager']
    clusters = config_manager.list_clusters()
    
    if not clusters:
        console.print("[yellow]No clusters configured[/yellow]")
        return
    
    table = Table(title="Configured Kafka Clusters")
    table.add_column("Name", style="cyan")
    table.add_column("Default", style="green")
    
    default_cluster = config_manager._config.get('default_cluster')
    
    for cluster_name in clusters:
        is_default = "✓" if cluster_name == default_cluster else ""
        table.add_row(cluster_name, is_default)
    
    console.print(table)


@config.command('set-default')
@click.argument('name')
@click.pass_context
def set_default(ctx, name):
    """Set the default cluster."""
    config_manager = ctx.obj['config_manager']
    try:
        config_manager.set_default_cluster(name)
        console.print(f"[green]✓[/green] Set '{name}' as default cluster")
    except ValueError as e:
        console.print(f"[red]Error:[/red] {e}")


@config.command('remove')
@click.argument('name')
@click.pass_context
def remove_cluster(ctx, name):
    """Remove a cluster configuration."""
    config_manager = ctx.obj['config_manager']
    
    if click.confirm(f"Are you sure you want to remove cluster '{name}'?"):
        config_manager.remove_cluster(name)
        console.print(f"[green]✓[/green] Removed cluster '{name}'")


@config.command('set-provider')
@click.argument('provider', type=click.Choice(['anthropic', 'gemini'], case_sensitive=False))
@click.pass_context
def set_provider(ctx, provider):
    """Set the AI provider (anthropic or gemini)."""
    config_manager = ctx.obj['config_manager']
    ai_provider = AIProvider(provider.lower())
    config_manager.set_ai_provider(ai_provider)
    console.print(f"[green]✓[/green] Set AI provider to '{provider}'")


@config.command('show-provider')
@click.pass_context
def show_provider(ctx):
    """Show the current AI provider."""
    config_manager = ctx.obj['config_manager']
    provider = config_manager.get_ai_provider()
    console.print(f"Current AI provider: [cyan]{provider.value}[/cyan]")


@cli.command()
@click.argument('query', nargs=-1)
@click.option('--cluster', help='Cluster to use (defaults to default cluster)')
@click.option('--provider', type=click.Choice(['anthropic', 'gemini'], case_sensitive=False),
              help='AI provider to use (overrides configured default)')
@click.option('--yes', '-y', is_flag=True, help='Skip confirmation prompts')
@click.pass_context
def ask(ctx, query, cluster, provider, yes):
    """Ask a question in natural language about Kafka operations.
    
    Examples:
        kafka-ai ask "show me all topics"
        kafka-ai ask "create a topic called events with 5 partitions"
        kafka-ai ask "what's the lag on my consumer group analytics-group"
        kafka-ai ask "list topics" --provider gemini
    """
    if not query:
        console.print("[red]Error:[/red] Please provide a query")
        return
    
    query_text = ' '.join(query)
    
    # Get cluster configuration
    config_manager = ctx.obj['config_manager']
    cluster_config = config_manager.get_cluster(cluster)
    
    if not cluster_config:
        console.print("[red]Error:[/red] No cluster configured. Use 'kafka-ai config add' to add a cluster.")
        return
    
    # Determine which AI provider to use
    if provider:
        ai_provider = AIProvider(provider.lower())
    else:
        ai_provider = config_manager.get_ai_provider()
    
    # Initialize AI engine
    try:
        ai_engine = create_ai_engine(ai_provider)
    except ValueError as e:
        console.print(f"[red]Error:[/red] {e}")
        if ai_provider == AIProvider.ANTHROPIC:
            console.print("Set ANTHROPIC_API_KEY environment variable or add it to .env file")
        else:
            console.print("Set GEMINI_API_KEY or GOOGLE_API_KEY environment variable or add it to .env file")
        return
    
    console.print(f"[dim]Using AI provider: {ai_engine.provider_name}[/dim]")
    
    # Parse the user's intent
    with console.status("[bold blue]Understanding your request..."):
        intent = ai_engine.parse_intent(query_text)
    
    if intent.get('operation') == 'error':
        console.print(f"[red]Error:[/red] {intent.get('error')}")
        return
    
    if intent.get('operation') == 'clarify':
        console.print(f"[yellow]Need clarification:[/yellow] {intent.get('explanation')}")
        return
    
    # Show what we're about to do
    console.print(Panel(intent.get('explanation', 'Executing operation...'), 
                       title="[bold cyan]Operation[/bold cyan]"))
    
    # Check if confirmation is required
    if intent.get('requires_confirmation', False) and not yes:
        if not click.confirm("Do you want to proceed?"):
            console.print("[yellow]Operation cancelled[/yellow]")
            return
    
    # Initialize Kafka client
    kafka_config = {
        'bootstrap.servers': cluster_config.bootstrap_servers,
        'security.protocol': cluster_config.security_protocol,
    }
    
    if cluster_config.sasl_mechanism:
        kafka_config['sasl.mechanism'] = cluster_config.sasl_mechanism
        kafka_config['sasl.username'] = cluster_config.sasl_username
        kafka_config['sasl.password'] = cluster_config.sasl_password
    
    kafka_client = KafkaClientWrapper(cluster_config.bootstrap_servers, **kafka_config)
    
    # Execute the operation
    operation = intent.get('operation')
    parameters = intent.get('parameters', {})
    
    try:
        with console.status("[bold blue]Executing..."):
            result = _execute_operation(kafka_client, operation, parameters)
        
        # Display the result
        _display_result(console, operation, result, ai_engine)
        
    except Exception as e:
        console.print(f"[red]Error executing operation:[/red] {e}")


def _execute_operation(client: KafkaClientWrapper, operation: str, parameters: dict):
    """Execute a Kafka operation."""
    if operation == 'list_topics':
        return client.list_topics(pattern=parameters.get('pattern'))
    
    elif operation == 'describe_topic':
        return client.describe_topic(parameters['topic_name'])
    
    elif operation == 'create_topic':
        result = client.create_topic(
            parameters['topic_name'],
            num_partitions=parameters.get('num_partitions', 1),
            replication_factor=parameters.get('replication_factor', 1),
            configs=parameters.get('configs')
        )
        return {'success': result, 'topic_name': parameters['topic_name']}
    
    elif operation == 'delete_topic':
        result = client.delete_topic(parameters['topic_name'])
        return {'success': result, 'topic_name': parameters['topic_name']}
    
    elif operation == 'add_partitions':
        result = client.add_partitions(
            parameters['topic_name'],
            parameters['total_partitions']
        )
        return {'success': result, 'topic_name': parameters['topic_name'], 
                'partitions': parameters['total_partitions']}
    
    elif operation == 'produce_message':
        result = client.produce_message(
            parameters['topic'],
            parameters['value'],
            key=parameters.get('key')
        )
        return {'success': result, 'topic': parameters['topic']}
    
    elif operation == 'consume_messages':
        return client.consume_messages(
            parameters['topic'],
            num_messages=parameters.get('num_messages', 10),
            from_beginning=parameters.get('from_beginning', False),
            group_id=parameters.get('group_id')
        )
    
    elif operation == 'list_consumer_groups':
        return client.list_consumer_groups()
    
    elif operation == 'describe_consumer_group':
        return client.describe_consumer_group(parameters['group_id'])
    
    elif operation == 'get_consumer_group_lag':
        return client.get_consumer_group_lag(parameters['group_id'])
    
    else:
        raise ValueError(f"Unknown operation: {operation}")


def _display_result(console: Console, operation: str, result, ai_engine: BaseAIEngine):
    """Display operation results in a user-friendly format."""
    
    if operation == 'list_topics':
        if not result:
            console.print("[yellow]No topics found[/yellow]")
            return
        
        table = Table(title=f"Topics ({len(result)})")
        table.add_column("Topic Name", style="cyan")
        
        for topic in result:
            table.add_row(topic)
        
        console.print(table)
    
    elif operation == 'describe_topic':
        if not result:
            console.print("[yellow]Topic not found[/yellow]")
            return
        
        table = Table(title=f"Topic: {result.name}")
        table.add_column("Property", style="cyan")
        table.add_column("Value", style="green")
        
        table.add_row("Partitions", str(result.partitions))
        table.add_row("Replication Factor", str(result.replication_factor))
        
        console.print(table)
        
        if result.configs:
            console.print("\n[bold]Configurations:[/bold]")
            config_table = Table()
            config_table.add_column("Config Key", style="cyan")
            config_table.add_column("Value", style="green")
            
            for key, value in result.configs.items():
                config_table.add_row(key, value)
            
            console.print(config_table)
    
    elif operation == 'consume_messages':
        if not result:
            console.print("[yellow]No messages found[/yellow]")
            return
        
        for i, msg in enumerate(result, 1):
            panel_content = f"""[cyan]Partition:[/cyan] {msg.partition}
[cyan]Offset:[/cyan] {msg.offset}
[cyan]Key:[/cyan] {msg.key or 'null'}
[cyan]Timestamp:[/cyan] {msg.timestamp}

[bold]Value:[/bold]
{msg.value}"""
            
            console.print(Panel(panel_content, title=f"[bold]Message {i}/{len(result)}[/bold]"))
    
    elif operation in ['create_topic', 'delete_topic', 'add_partitions', 'produce_message']:
        if result.get('success'):
            console.print(f"[green]✓ Operation completed successfully[/green]")
        else:
            console.print(f"[red]✗ Operation failed[/red]")
    
    elif operation == 'list_consumer_groups':
        if not result:
            console.print("[yellow]No consumer groups found[/yellow]")
            return
        
        table = Table(title=f"Consumer Groups ({len(result)})")
        table.add_column("Group ID", style="cyan")
        
        for group in result:
            table.add_row(group)
        
        console.print(table)
    
    elif operation == 'describe_consumer_group':
        if not result:
            console.print("[yellow]Consumer group not found[/yellow]")
            return
        
        table = Table(title=f"Consumer Group: {result.group_id}")
        table.add_column("Property", style="cyan")
        table.add_column("Value", style="green")
        
        table.add_row("State", result.state)
        table.add_row("Members", str(result.members))
        
        console.print(table)
    
    elif operation == 'get_consumer_group_lag':
        if not result:
            console.print("[yellow]No lag information available[/yellow]")
            return
        
        table = Table(title="Consumer Group Lag")
        table.add_column("Topic", style="cyan")
        table.add_column("Partition", style="yellow")
        table.add_column("Offset", style="green")
        
        for key, info in result.items():
            table.add_row(
                info['topic'],
                str(info['partition']),
                str(info['offset'])
            )
        
        console.print(table)
    
    else:
        # Fallback: display as JSON
        console.print(JSON(json.dumps(result, indent=2, default=str)))


if __name__ == '__main__':
    cli()
