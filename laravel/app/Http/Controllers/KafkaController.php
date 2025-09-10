<?php

namespace App\Http\Controllers;

use Illuminate\Http\Request;
use RdKafka\Producer;
use RdKafka\Conf;
use Illuminate\Support\Facades\Log;

class KafkaController extends Controller
{
    public function send(Request $request)
    {
        $message = $request->input('message');

        Log::info("Mensagem recebida no KafkaController: " . $message);

        $conf = new Conf();
        $producer = new Producer($conf);

        $brokers = env('KAFKA_BROKERS', 'kafka:9092');
        $producer->addBrokers($brokers);

        $topic = $producer->newTopic('chat');

        $topic->produce(RD_KAFKA_PARTITION_UA, 0, $message);

        $result = $producer->flush(500);
        if ($result === RD_KAFKA_RESP_ERR_NO_ERROR) {
            Log::info("Flush OK, mensagem confirmada no Kafka");
            return response()->json([
                'status' => 'ok',
                'message' => $message
            ]);
        } else {
            Log::error("Falha ao enviar mensagem para Kafka: " . $message);
            return response()->json([
                'status' => 'error',
                'message' => 'Falha ao enviar mensagem para Kafka'
            ], 500);
        }
    }
}
