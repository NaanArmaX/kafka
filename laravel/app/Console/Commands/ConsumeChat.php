<?php

namespace App\Console\Commands;

use Illuminate\Console\Command;
use RdKafka\KafkaConsumer;

class ConsumeChat extends Command
{
    protected $signature = 'chat:consume';
    protected $description = 'Consume Kafka chat messages';

    public function handle()
    {
        $conf = new \RdKafka\Conf();
        $conf->set('group.id', 'chat-group');

        $consumer = new KafkaConsumer($conf);
        $consumer->subscribe(['chat']);

        $this->info("Listening for messages...");

        while (true) {
            $message = $consumer->consume(120*1000);
            if ($message) {
                if ($message->err) {
                    $this->error($message->errstr());
                } else {
                    \Illuminate\Support\Facades\Redis::publish('chat-channel', $message->payload);
                    $this->info("Message: " . $message->payload);
                }
            }
        }
    }
}
