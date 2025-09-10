<?php

// Habilita exibição de erros
error_reporting(E_ALL);
ini_set('display_errors', 1);

echo "Iniciando teste de Kafka...\n";

// Configuração do broker com debug ativado
$conf = new RdKafka\Conf();
$conf->set('metadata.broker.list', 'dazzling_lehmann:9092');
$conf->set('debug', 'all'); // logs detalhados

// Callback para log de debug
$conf->setLogCb(function ($level, $fac, $buf) {
    echo "LOG [$fac] $buf\n";
});

$producer = new RdKafka\Producer($conf);
echo "Producer criado.\n";

// Cria tópico
$topicName = "teste";
$topic = $producer->newTopic($topicName);
echo "Tópico '$topicName' criado.\n";

// Envia mensagem de teste
$message = "Mensagem de debug " . date('Y-m-d H:i:s');
echo "Enviando mensagem: $message\n";
$topic->produce(RD_KAFKA_PARTITION_UA, 0, $message);

// Flush com timeout maior
$flushResult = $producer->flush(5000); // 5 segundos

if ($flushResult === RD_KAFKA_RESP_ERR_NO_ERROR) {
    echo "Mensagem enviada com sucesso!\n";
} else {
    echo "Falha ao enviar mensagem, flush result: $flushResult\n";
}

// Teste de conexão direta ao broker via PHP
$host = "dazzling_lehmann";
$port = 9092;
$fp = @fsockopen($host, $port, $errno, $errstr, 2);
if ($fp) {
    echo "Conectou ao Kafka via fsockopen ($host:$port)!\n";
    fclose($fp);
} else {
    echo "Falha na conexão fsockopen: $errstr ($errno)\n";
}

echo "Debug completo finalizado.\n";
