package com.example.consumer.service;

import com.example.consumer.dto.OrderCreatedEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

@Service
public class OrderProducer {

    @KafkaListener(topics="orders",concurrency = "2")
    public void consume(OrderCreatedEvent event,  // Ini adalah isi message Kafka yang sudah diubah Spring Kafka menjadi object Java.
                        Acknowledgment acknowledgment, // Ini object yang diberikan Spring Kafka agar kode Anda bisa melakukan manual acknowledgment.
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition, // Ini mengambil nomor partition dari record yang sedang diterima.
                        @Header(KafkaHeaders.OFFSET) long offset){ // Ini mengambil offset record yang sedang diproses.
        // @Header diperlukan pada partition dan offset karena kedua nilai tersebut berasal dari metadata header yang disediakan Spring Kafka, bukan dari isi OrderCreatedEvent
        // Metadata = informasi tentang message, bukan isi message-nya.
        System.out.println("Order ID : "+event.getOrderId());
        System.out.println("Product : "+event.getProduct());
        System.out.println("Partition :"+partition);
        System.out.println("Offset : "+offset);
        System.out.println("Thread : " + Thread.currentThread().getName());
        System.out.println("SEDANG MEMPROSES...");

        try{
            Thread.sleep(30000);
        } catch (InterruptedException e){
            Thread.currentThread().interrupt();
        }

        System.out.println("Selesai Memproses");

        if(event.getOrderId()==999L){
            throw new RuntimeException("Simulasi gagal");
        }

        System.out.println("Order Berhasil diproses");

        if(sudahDiproses(event.getOrderId())){
            System.out.println("ORDER SUDAH PERNAH DIPROSES");
            acknowledgment.acknowledge();
            return;
        }

        simpanKeDatabase(event.getOrderId());
        System.out.println("SELESAI simpanKeDatabase()");
        System.out.println("DATABASE SUDAH BERHASIL, MENUNGGU...");

        try{
            Thread.sleep(30000);
        } catch(InterruptedException e){
            Thread.currentThread().interrupt();
            return; // Tujuannya agar method langsung berhenti jika thread ter-interrupt, sehingga kode acknowledgment.acknowledge() tidak dijalankan setelah interupsi.
        }

        acknowledgment.acknowledge();
        System.out.println("ACKNOWLEDGE SUDAH DIPANGGIL");
    }

    private Boolean sudahDiproses(Long orderId){
        try{
            Path path = Path.of("processed-orders.txt");

            if(!Files.exists(path)){
                return false;
            }

            String isi = Files.readString(path);

            return isi.contains("Order "+orderId+" berhasil disimpan");

        } catch (Exception E){
            throw new RuntimeException();
        }
    }

    private void simpanKeDatabase(Long orderId){
        try{
            Path path = Path.of("processed-orders.txt");
            Files.writeString(path,"Order "+orderId+" berhasil disimpan",StandardOpenOption.CREATE,StandardOpenOption.APPEND);
            System.out.println("DATABASE: Order "+orderId+" berhasil disimpan");
        } catch(Exception e) {
            throw new RuntimeException(e);
        }
    }

}
