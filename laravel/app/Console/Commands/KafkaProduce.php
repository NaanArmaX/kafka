<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use RdKafka\Producer;

class KafkaProduce extends Command
{
    protected $signature = 'kafka:produce {message}';
    protected $description = 'Envia mensagem para Kafka';

    public function handle()
    {
        $message = $this->argument('message');

        // Configuração do broker do Kafka via Conf
        $conf = new \RdKafka\Conf();
        $conf->set('metadata.broker.list', 'kafka:9092');

        // Cria o produtor usando apenas Conf
        $producer = new Producer($conf);

        // Cria o tópico
        $topicName = "teste";
        $topic = $producer->newTopic($topicName);

        // Envia a mensagem
        $topic->produce(RD_KAFKA_PARTITION_UA, 0, $message);

        // Flush com timeout maior para garantir envio
        $result = $producer->flush(1000); // 5 segundos

        if ($result === RD_KAFKA_RESP_ERR_NO_ERROR) {
            $this->info("Mensagem enviada com sucesso: $message");
        } else {
            $this->error("Falha ao enviar mensagem: $message");
        }
    }
}
