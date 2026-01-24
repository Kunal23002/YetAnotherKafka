"""
CLI Interface for YetAnotherKafka

Provides command-line commands for managing producers, consumers, and topics
"""
import click
import httpx
import asyncio
from rich.console import Console
from rich.table import Table
from typing import Optional

console = Console()

# Orchestrator API base URL
BASE_URL = "http://localhost:8000/api"


@click.group()
def yak():
    """YetAnotherKafka - Distributed Message Streaming Platform"""
    pass


@yak.command()
@click.argument('topic')
@click.option('--interactive/--no-interactive', default=True, help='Interactive mode')
@click.option('--broker', default='broker-1', help='Broker host')
def producer(topic, interactive, broker):
    """Create a producer for TOPIC"""
    console.print(f"[bold green]Creating producer for topic '{topic}'...[/bold green]")
    
    try:
        response = httpx.post(
            f"{BASE_URL}/producer/create",
            json={
                "topic": topic,
                "interactive": interactive,
                "broker_host": broker
            },
            timeout=10.0
        )
        
        if response.status_code == 200:
            data = response.json()
            console.print(f"[green]✓ Producer created: {data['container_id']}[/green]")
            console.print(f"  Topic: {data['topic']}")
            console.print(f"  Container ID: {data['full_id']}")
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


@yak.command()
@click.argument('topic')
@click.option('--consumer-id', default=None, help='Consumer ID')
@click.option('--from-beginning', is_flag=True, help='Consume from beginning')
@click.option('--broker', default='broker-1', help='Broker host')
def consumer(topic, consumer_id, from_beginning, broker):
    """Create a consumer for TOPIC"""
    console.print(f"[bold blue]Creating consumer for topic '{topic}'...[/bold blue]")
    
    try:
        response = httpx.post(
            f"{BASE_URL}/consumer/create",
            json={
                "topic": topic,
                "consumer_id": consumer_id,
                "from_beginning": from_beginning,
                "broker_host": broker
            },
            timeout=10.0
        )
        
        if response.status_code == 200:
            data = response.json()
            console.print(f"[green]✓ Consumer created: {data['container_id']}[/green]")
            console.print(f"  Topic: {data['topic']}")
            console.print(f"  Consumer ID: {data['consumer_id']}")
            console.print(f"  Container ID: {data['full_id']}")
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


@yak.command()
def ps():
    """List active containers"""
    try:
        response = httpx.get(f"{BASE_URL}/containers", timeout=5.0)
        
        if response.status_code == 200:
            data = response.json()
            containers = data['containers']
            
            if not containers:
                console.print("[yellow]No active containers[/yellow]")
                return
            
            # Create table
            table = Table(title="Active Containers")
            table.add_column("ID", style="cyan")
            table.add_column("Type", style="magenta")
            table.add_column("Topic", style="green")
            table.add_column("Consumer ID", style="blue")
            table.add_column("Status", style="yellow")
            
            for container in containers:
                table.add_row(
                    container['container_id'],
                    container['type'],
                    container['topic'],
                    container.get('consumer_id') or '-',
                    container['status']
                )
            
            console.print(table)
            console.print(f"\n[bold]Total: {len(containers)} containers[/bold]")
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


@yak.command()
def topics():
    """List all topics"""
    try:
        response = httpx.get(f"{BASE_URL}/topics", timeout=5.0)
        
        if response.status_code == 200:
            data = response.json()
            topics_list = data['topics']
            
            if not topics_list:
                console.print("[yellow]No topics found[/yellow]")
                return
            
            # Create table
            table = Table(title="Topics")
            table.add_column("Topic", style="cyan")
            table.add_column("Producers", style="green")
            table.add_column("Consumers", style="blue")
            
            for topic in topics_list:
                table.add_row(
                    topic['name'],
                    str(topic['producers']),
                    str(topic['consumers'])
                )
            
            console.print(table)
            console.print(f"\n[bold]Total: {len(topics_list)} topics[/bold]")
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


@yak.command()
@click.argument('container_id')
def stop(container_id):
    """Stop a container"""
    console.print(f"[yellow]Stopping container {container_id}...[/yellow]")
    
    try:
        response = httpx.post(
            f"{BASE_URL}/container/stop",
            json={"container_id": container_id},
            timeout=10.0
        )
        
        if response.status_code == 200:
            console.print(f"[green]✓ Container {container_id} stopped[/green]")
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


@yak.command()
@click.argument('container_id')
@click.option('--tail', default=100, help='Number of log lines')
def logs(container_id, tail):
    """Get logs from a container"""
    try:
        response = httpx.get(
            f"{BASE_URL}/container/{container_id}/logs",
            params={"tail": tail},
            timeout=5.0
        )
        
        if response.status_code == 200:
            data = response.json()
            console.print(f"[bold]Logs for {container_id}:[/bold]\n")
            console.print(data['logs'])
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


@yak.command()
def stats():
    """Show cluster statistics"""
    try:
        response = httpx.get(f"{BASE_URL}/stats", timeout=5.0)
        
        if response.status_code == 200:
            data = response.json()
            stats = data['stats']
            
            console.print("[bold cyan]Cluster Statistics[/bold cyan]")
            console.print(f"  Total Containers: {stats['total_containers']}")
            console.print(f"  Producers: {stats['producers']}")
            console.print(f"  Consumers: {stats['consumers']}")
            console.print(f"  Topics: {stats['topics']}")
        else:
            console.print(f"[red]Error: {response.text}[/red]")
    
    except Exception as e:
        console.print(f"[red]Error: {e}[/red]")


if __name__ == '__main__':
    yak()
