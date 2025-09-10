<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;

class ConsumeKafka extends Command
{
    protected $signature = 'kafka:consume';
    protected $description = 'Consumir mensagens do Kafka';

    public function handle()
    {
        $conf = new \RdKafka\Conf();
        $conf->set('group.id', 'laravel-group');

        // Adiciona a configuração do broker correto
        $conf->set('metadata.broker.list', 'kafka:9092');

        $consumer = new \RdKafka\KafkaConsumer($conf);
        $consumer->subscribe(['teste']);

        $this->info("Consumindo mensagens...");

        while (true) {
            $message = $consumer->consume(5000); 
            if ($message) {
                switch ($message->err) {
                    case RD_KAFKA_RESP_ERR_NO_ERROR:
                        $this->info("Recebido: " . $message->payload);
                        break;
                    case RD_KAFKA_RESP_ERR__PARTITION_EOF:
                        $this->info("Fim da partição");
                        break;
                    case RD_KAFKA_RESP_ERR__TIMED_OUT:
                        $this->info("Timeout aguardando mensagens...");
                        break;
                    default:
                        $this->error($message->errstr());
                        break;
                }
            }
        }
    }
}
