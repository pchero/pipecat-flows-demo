"""Restaurant demo flow: food ordering (pizza/sushi) + table reservation.

Uses static flow_config with transition_to for node routing.
Function definitions use Gemini function_declarations format.
"""

from pipecat_flows.types import FlowConfig


def create_flow_config() -> FlowConfig:
    """Return the complete restaurant flow configuration."""
    return {
        "initial_node": "greeting",
        "nodes": {
            "greeting": {
                "role_messages": [
                    {
                        "role": "system",
                        "content": (
                            "You are a friendly host at Hamsai Restaurant. "
                            "Keep responses short and conversational — 1-2 sentences max. "
                            "You have a warm, upbeat personality."
                        ),
                    }
                ],
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Welcome the caller to Hamsai Restaurant. "
                            "Ask if they would like to order food or make a table reservation."
                        ),
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "choose_order_food",
                                "description": "Customer wants to order food",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "choose_food_type",
                            },
                            {
                                "name": "choose_reservation",
                                "description": "Customer wants to make a table reservation",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "reservation",
                            },
                        ]
                    }
                ],
            },
            "choose_food_type": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": "Ask the customer what type of food they'd like: pizza or sushi.",
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "choose_pizza",
                                "description": "Customer wants pizza",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "order_pizza",
                            },
                            {
                                "name": "choose_sushi",
                                "description": "Customer wants sushi",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "order_sushi",
                            },
                        ]
                    }
                ],
            },
            "order_pizza": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Help the customer order pizza. Ask for:\n"
                            "1. Size: small ($10), medium ($15), or large ($20)\n"
                            "2. Type: pepperoni, cheese, supreme, or vegetarian\n"
                            "Collect both before confirming."
                        ),
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "confirm_pizza_order",
                                "description": "Confirm the pizza order with size and type",
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "size": {
                                            "type": "string",
                                            "enum": ["small", "medium", "large"],
                                            "description": "Pizza size",
                                        },
                                        "pizza_type": {
                                            "type": "string",
                                            "enum": ["pepperoni", "cheese", "supreme", "vegetarian"],
                                            "description": "Type of pizza",
                                        },
                                    },
                                    "required": ["size", "pizza_type"],
                                },
                                "transition_to": "confirm_order",
                            }
                        ]
                    }
                ],
            },
            "order_sushi": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Help the customer order sushi. Ask for:\n"
                            "1. Roll type: california, spicy tuna, salmon, or dragon\n"
                            "2. Number of rolls: 1 to 10 ($8 per roll)\n"
                            "Collect both before confirming."
                        ),
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "confirm_sushi_order",
                                "description": "Confirm the sushi order with roll type and count",
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "roll_type": {
                                            "type": "string",
                                            "enum": ["california", "spicy_tuna", "salmon", "dragon"],
                                            "description": "Type of sushi roll",
                                        },
                                        "roll_count": {
                                            "type": "integer",
                                            "description": "Number of rolls (1-10)",
                                        },
                                    },
                                    "required": ["roll_type", "roll_count"],
                                },
                                "transition_to": "confirm_order",
                            }
                        ]
                    }
                ],
            },
            "confirm_order": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Read back the customer's order and total price. "
                            "Ask if they'd like to confirm or make changes."
                        ),
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "place_order",
                                "description": "Customer confirms the order",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "end",
                            },
                            {
                                "name": "revise_order",
                                "description": "Customer wants to change their order",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "choose_food_type",
                            },
                        ]
                    }
                ],
            },
            "reservation": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Help the customer make a table reservation. Ask for:\n"
                            "1. Date (any upcoming date)\n"
                            "2. Time (we're open 11am-10pm)\n"
                            "3. Party size (1-12 guests)\n"
                            "Collect all three before confirming."
                        ),
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "confirm_reservation",
                                "description": "Confirm the reservation details",
                                "parameters": {
                                    "type": "object",
                                    "properties": {
                                        "date": {
                                            "type": "string",
                                            "description": "Reservation date",
                                        },
                                        "time": {
                                            "type": "string",
                                            "description": "Reservation time",
                                        },
                                        "party_size": {
                                            "type": "integer",
                                            "description": "Number of guests (1-12)",
                                        },
                                    },
                                    "required": ["date", "time", "party_size"],
                                },
                                "transition_to": "confirm_reservation",
                            }
                        ]
                    }
                ],
            },
            "confirm_reservation": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Read back the reservation details. "
                            "Ask if they'd like to confirm or make changes."
                        ),
                    }
                ],
                "functions": [
                    {
                        "function_declarations": [
                            {
                                "name": "book_reservation",
                                "description": "Customer confirms the reservation",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "end",
                            },
                            {
                                "name": "revise_reservation",
                                "description": "Customer wants to change reservation details",
                                "parameters": {"type": "object", "properties": {}},
                                "transition_to": "reservation",
                            },
                        ]
                    }
                ],
            },
            "end": {
                "task_messages": [
                    {
                        "role": "system",
                        "content": (
                            "Thank the customer warmly. Say goodbye and that you look forward "
                            "to seeing them. Keep it brief — one sentence."
                        ),
                    }
                ],
                "functions": [],
                "post_actions": [
                    {"type": "end_conversation"},
                ],
            },
        },
    }
