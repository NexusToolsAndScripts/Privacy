# -- requirements.txt --
# Before running this script, you need to install the `websockets` library.
# You can do this by running `pip install websockets`.
# This file is for reference to help you manage dependencies.

import asyncio
import json
import websockets

# A dictionary to store connected clients, organized by room ID.
# Each key is a room ID, and the value is a set of connected clients in that room.
rooms = {}

async def register_client(websocket, path):
    """
    Registers a new client to a specific chat room based on the URL path.
    """
    # The path will be something like "/chat/room_id"
    path_parts = path.split('/')
    if len(path_parts) < 3 or path_parts[1] != "chat":
        print(f"Invalid path: {path}. Disconnecting client.")
        await websocket.close()
        return

    room_id = path_parts[2]
    
    # Create the room if it doesn't exist
    if room_id not in rooms:
        rooms[room_id] = set()

    # Add the new client to the room's set
    rooms[room_id].add(websocket)
    print(f"Client connected to room '{room_id}'. Total clients in room: {len(rooms[room_id])}")
    
    # Broadcast a "new user joined" message to the room
    await broadcast(room_id, f"A new user has joined room '{room_id}'.")
    return room_id

async def unregister_client(room_id, websocket):
    """
    Unregisters a client from a chat room.
    """
    if room_id in rooms and websocket in rooms[room_id]:
        rooms[room_id].remove(websocket)
        print(f"Client disconnected from room '{room_id}'. Remaining clients: {len(rooms[room_id])}")
        
        # If the room is now empty, remove it to save memory
        if not rooms[room_id]:
            del rooms[room_id]
            print(f"Room '{room_id}' is now empty and has been removed.")

async def broadcast(room_id, message):
    """
    Sends a message to all clients in a specific room.
    """
    if room_id in rooms:
        # Use websockets.broadcast to send the message efficiently
        websockets.broadcast(rooms[room_id], json.dumps({"message": message}))

async def handle_client(websocket, path):
    """
    Main handler for each client connection.
    It registers the client, listens for messages, and handles disconnections.
    """
    room_id = None
    try:
        room_id = await register_client(websocket, path)
        if room_id is None:
            return

        async for message in websocket:
            try:
                # Assuming the message is a JSON string from the client
                data = json.loads(message)
                sender = data.get("sender", "Anonymous")
                content = data.get("message", "No content")
                
                # Create a standardized message for broadcasting
                broadcast_message = {
                    "sender": sender,
                    "message": content
                }
                
                print(f"Room '{room_id}' received message from {sender}: {content}")
                
                # Broadcast the message to the other clients in the same room.
                websockets.broadcast(rooms[room_id], json.dumps(broadcast_message))
                
            except json.JSONDecodeError:
                print("Received non-JSON message from client.")
                await websocket.send(json.dumps({"message": "Error: Invalid message format. Please send valid JSON."}))
            
    except websockets.exceptions.ConnectionClosed:
        print(f"Connection closed by client.")
    finally:
        # Ensure the client is unregistered on disconnect
        if room_id:
            await unregister_client(room_id, websocket)

async def main():
    """
    Starts the WebSocket server.
    """
    port = 8765
    try:
        # Start the server on localhost at the specified port
        async with websockets.serve(handle_client, "localhost", port):
            print(f"WebSocket server started on ws://localhost:{port}")
            # Keep the server running indefinitely
            await asyncio.Future()
    except Exception as e:
        print(f"Failed to start server: {e}")

if __name__ == "__main__":
    # Run the main asynchronous function
    asyncio.run(main())
