import json
from channels.generic.websocket import AsyncWebsocketConsumer
from channels.db import database_sync_to_async
from django.contrib.auth.models import User
from .models import Message

class ChatConsumer(AsyncWebsocketConsumer):
    async def connect(self):
        self.room_group_name = 'chat_room'
        
        await self.channel_layer.group_add(
            self.room_group_name,
            self.channel_name
        )
        
        await self.accept()
        
        # Send previous messages
        messages = await self.get_messages()
        await self.send(text_data=json.dumps({
            'type': 'previous_messages',
            'messages': messages
        }))
    
    async def disconnect(self, close_code):
        await self.channel_layer.group_discard(
            self.room_group_name,
            self.channel_name
        )
    
    async def receive(self, text_data):
        data = json.loads(text_data)
        message = data['message']
        username = data['username']
        
        # Save message to database
        await self.save_message(username, message)
        
        # Send message to room group
        await self.channel_layer.group_send(
            self.room_group_name,
            {
                'type': 'chat_message',
                'message': message,
                'username': username,
            }
        )
    
    async def chat_message(self, event):
        message = event['message']
        username = event['username']
        
        await self.send(text_data=json.dumps({
            'type': 'chat',
            'message': message,
            'username': username,
        }))
    
    @database_sync_to_async
    def save_message(self, username, message):
        user = User.objects.get(username=username)
        Message.objects.create(user=user, content=message)
    
    @database_sync_to_async
    def get_messages(self):
        messages = Message.objects.all().order_by('-timestamp')[:50]
        return [{
            'username': msg.user.username,
            'message': msg.content,
            'timestamp': msg.timestamp.strftime('%Y-%m-%d %H:%M:%S')
        } for msg in reversed(messages)]