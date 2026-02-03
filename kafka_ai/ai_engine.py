"""AI engine for translating natural language to Kafka operations."""
import json
import os
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional

from kafka_ai.config import AIProvider


SYSTEM_PROMPT = """You are an AI assistant that helps users interact with Apache Kafka clusters through natural language commands.

Your role is to:
1. Understand the user's intent from their natural language query
2. Translate that intent into a structured Kafka operation
3. Extract relevant parameters from the user's request

Available Kafka operations:
- list_topics: List all topics (supports pattern matching)
- describe_topic: Get detailed information about a specific topic
- create_topic: Create a new topic with specified partitions and replication factor
- delete_topic: Delete a topic (destructive operation - requires confirmation)
- add_partitions: Add more partitions to an existing topic
- produce_message: Send a message to a topic
- consume_messages: Read messages from a topic
- list_consumer_groups: List all consumer groups
- describe_consumer_group: Get information about a consumer group
- get_consumer_group_lag: Get lag information for a consumer group

You must respond with a JSON object containing:
{
  "operation": "<operation_name>",
  "parameters": {<operation_specific_parameters>},
  "requires_confirmation": <boolean>,
  "explanation": "<brief explanation of what will be done>"
}

Parameter specifications for each operation:

list_topics:
  - pattern (optional): regex pattern to filter topics

describe_topic:
  - topic_name: name of the topic

create_topic:
  - topic_name: name for the new topic
  - num_partitions (default: 1): number of partitions
  - replication_factor (default: 1): replication factor
  - configs (optional): dict of topic configurations

delete_topic:
  - topic_name: name of the topic to delete
  (always set requires_confirmation: true)

add_partitions:
  - topic_name: name of the topic
  - total_partitions: new total number of partitions (must be greater than current)

produce_message:
  - topic: topic name
  - value: message content
  - key (optional): message key

consume_messages:
  - topic: topic name
  - num_messages (default: 10): number of messages to consume
  - from_beginning (default: false): whether to start from the beginning
  - group_id (optional): consumer group ID

list_consumer_groups:
  (no parameters)

describe_consumer_group:
  - group_id: consumer group ID

get_consumer_group_lag:
  - group_id: consumer group ID

Examples:

User: "show me all topics"
Response: {
  "operation": "list_topics",
  "parameters": {},
  "requires_confirmation": false,
  "explanation": "Listing all topics in the cluster"
}

User: "create a topic called user-events with 10 partitions"
Response: {
  "operation": "create_topic",
  "parameters": {
    "topic_name": "user-events",
    "num_partitions": 10,
    "replication_factor": 1
  },
  "requires_confirmation": false,
  "explanation": "Creating topic 'user-events' with 10 partitions and replication factor 1"
}

User: "show me the last 20 messages from payments-topic"
Response: {
  "operation": "consume_messages",
  "parameters": {
    "topic": "payments-topic",
    "num_messages": 20,
    "from_beginning": false
  },
  "requires_confirmation": false,
  "explanation": "Consuming the last 20 messages from topic 'payments-topic'"
}

User: "delete the test-topic"
Response: {
  "operation": "delete_topic",
  "parameters": {
    "topic_name": "test-topic"
  },
  "requires_confirmation": true,
  "explanation": "Deleting topic 'test-topic' (this is a destructive operation)"
}

Important rules:
- For destructive operations (delete_topic), ALWAYS set requires_confirmation to true
- Extract all relevant parameters from the user's query
- Use sensible defaults when parameters aren't specified
- If the user's intent is unclear, set operation to "clarify" and explain what information you need
- Always respond with valid JSON
"""


class BaseAIEngine(ABC):
    """Abstract base class for AI engines."""
    
    @abstractmethod
    def parse_intent(self, user_query: str, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Parse user's natural language query into a structured Kafka operation."""
        pass
    
    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Return the name of the AI provider."""
        pass


class AnthropicEngine(BaseAIEngine):
    """AI engine using Anthropic's Claude."""
    
    def __init__(self, api_key: Optional[str] = None):
        """Initialize the Anthropic AI engine."""
        self.api_key = api_key or os.getenv("ANTHROPIC_API_KEY")
        if not self.api_key:
            raise ValueError("ANTHROPIC_API_KEY environment variable not set")
        
        from anthropic import Anthropic
        self.client = Anthropic(api_key=self.api_key)
    
    @property
    def provider_name(self) -> str:
        return "Anthropic Claude"
    
    def parse_intent(self, user_query: str, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Parse user's natural language query into a structured Kafka operation."""
        user_message = user_query
        if context:
            context_str = json.dumps(context, indent=2)
            user_message = f"Context from previous interaction:\n{context_str}\n\nNew query: {user_query}"
        
        try:
            response = self.client.messages.create(
                model="claude-sonnet-4-20250514",
                max_tokens=1000,
                system=SYSTEM_PROMPT,
                messages=[
                    {"role": "user", "content": user_message}
                ]
            )
            
            response_text = response.content[0].text
            result = json.loads(response_text)
            return result
            
        except json.JSONDecodeError as e:
            return {
                "operation": "error",
                "error": f"Failed to parse AI response as JSON: {e}",
                "raw_response": response_text if 'response_text' in locals() else None
            }
        except Exception as e:
            return {
                "operation": "error",
                "error": f"AI request failed: {str(e)}"
            }


class GeminiEngine(BaseAIEngine):
    """AI engine using Google's Gemini."""
    
    def __init__(self, api_key: Optional[str] = None):
        """Initialize the Gemini AI engine."""
        self.api_key = api_key or os.getenv("GEMINI_API_KEY") or os.getenv("GOOGLE_API_KEY")
        if not self.api_key:
            raise ValueError("GEMINI_API_KEY or GOOGLE_API_KEY environment variable not set")
        
        from google import genai
        self.client = genai.Client(api_key=self.api_key)
        self.model_name = "gemini-2.5-flash"
    
    @property
    def provider_name(self) -> str:
        return "Google Gemini"
    
    def parse_intent(self, user_query: str, context: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        """Parse user's natural language query into a structured Kafka operation."""
        user_message = user_query
        if context:
            context_str = json.dumps(context, indent=2)
            user_message = f"Context from previous interaction:\n{context_str}\n\nNew query: {user_query}"
        
        # Combine system prompt with user message
        full_prompt = f"{SYSTEM_PROMPT}\n\nUser request: {user_message}"
        
        try:
            response = self.client.models.generate_content(
                model=self.model_name,
                contents=full_prompt
            )
            response_text = response.text
            
            # Clean up response - Gemini sometimes wraps JSON in markdown code blocks
            if response_text.startswith("```json"):
                response_text = response_text[7:]
            if response_text.startswith("```"):
                response_text = response_text[3:]
            if response_text.endswith("```"):
                response_text = response_text[:-3]
            response_text = response_text.strip()
            
            result = json.loads(response_text)
            return result
            
        except json.JSONDecodeError as e:
            return {
                "operation": "error",
                "error": f"Failed to parse AI response as JSON: {e}",
                "raw_response": response_text if 'response_text' in locals() else None
            }
        except Exception as e:
            return {
                "operation": "error",
                "error": f"AI request failed: {str(e)}"
            }


def create_ai_engine(provider: AIProvider, api_key: Optional[str] = None) -> BaseAIEngine:
    """Factory function to create the appropriate AI engine.
    
    Args:
        provider: The AI provider to use
        api_key: Optional API key (uses environment variable if not provided)
        
    Returns:
        An instance of the appropriate AI engine
    """
    if provider == AIProvider.ANTHROPIC:
        return AnthropicEngine(api_key=api_key)
    elif provider == AIProvider.GEMINI:
        return GeminiEngine(api_key=api_key)
    else:
        raise ValueError(f"Unsupported AI provider: {provider}")


# Backwards compatibility alias
class AIEngine(AnthropicEngine):
    """Backwards compatible alias for AnthropicEngine."""
    pass
