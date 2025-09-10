<?php

use Illuminate\Support\Facades\Route;
use App\Http\Controllers\KafkaController;
use Illuminate\Http\Request;


Route::get('/', function () {
    return view('welcome');
});

Route::get('/chat', function () {
    return view('chat');
});

Route::post('/send', [KafkaController::class, 'send']);

Route::get('/stream', function () {
    $conf = new \RdKafka\Conf();
    $conf->set('group.id', 'laravel-group');
    $conf->set('bootstrap.servers', 'kafka:9092');

    $consumer = new \RdKafka\KafkaConsumer($conf);
    $consumer->subscribe(['chat']);

    return response()->stream(function () use ($consumer) {
        
        if (ob_get_level() > 0) {
            ob_end_flush();
        }
        ob_implicit_flush(true);

        while (true) {
            $message = $consumer->consume(100);

            if ($message && $message->err === RD_KAFKA_RESP_ERR_NO_ERROR) {
                \Log::info("Mensagem recebida do Kafka no /stream: " . $message->payload);

                echo "data: " . json_encode(['message' => $message->payload]) . "\n\n";
            } else {
                echo ": ping\n\n";
            }

            flush();
            usleep(100000);
        }
    }, 200, [
        'Content-Type'  => 'text/event-stream',
        'Cache-Control' => 'no-cache',
        'Connection'    => 'keep-alive',
    ]);
});
