<!DOCTYPE html>
<html>
<head>
    <title>Chat Kafka</title>
    <meta name="csrf-token" content="{{ csrf_token() }}">
</head>
<body>
    <div id="messages"></div>
    <input type="text" id="message" placeholder="Escreva aqui..." />
    <button onclick="sendMessage()">Enviar</button>

    <script src="//cdnjs.cloudflare.com/ajax/libs/axios/1.5.0/axios.min.js"></script>
    <script>
        const evtSource = new EventSource('/stream');
        evtSource.onmessage = function(event) {
            let data = JSON.parse(event.data);
            let div = document.getElementById('messages');
            div.innerHTML += '<p>' + data.message + '</p>';
        };

        function sendMessage() {
            let msg = document.getElementById('message').value;
            axios.post('/send', { message: msg })
                .then(() => document.getElementById('message').value = '');
        }
    </script>
</body>
</html>
