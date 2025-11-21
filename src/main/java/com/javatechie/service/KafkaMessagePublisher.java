package com.javatechie.service;

import com.javatechie.dto.Customer;
import com.javatechie.dto.User;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
public class KafkaMessagePublisher {
    @Autowired
    private KafkaTemplate<String,Customer> template;

    @Autowired
    private KafkaTemplate<String, User> template2;

    @Value("javatechie-usertopic")
    private String topic;

    @Autowired
    private KafkaTemplate<String,String> template1;
    public void sendMessageToTopic(String message){
        CompletableFuture<SendResult<String, String>> future = template1.send("javastudent-topic",3,null,null, message);
        future.whenComplete((result,ex)->{
            if(ex==null) {
                System.out.println("Sent message=[" + message +
                        "] with offset=[" + result.getRecordMetadata().offset() +
                        "] with partition=["+ result.getRecordMetadata().partition() + "]");
            } else{
                System.out.println("Unable to send message=["+
                        message+"] due to : "+ex.getMessage());
            }
        });
    }

    public void sendMessageToTopicOnParticularPartition(String message){
        template1.send("javastudent-topic",0,null, "Test0");
        template1.send("javastudent-topic",1,null, "Test1");
        template1.send("javastudent-topic",2,null, "Test2");
        template1.send("javastudent-topic",3,null, "This");
        template1.send("javastudent-topic",3,null, "is");
        template1.send("javastudent-topic",3,null, "to");
        template1.send("javastudent-topic",3,null, "check");
        template1.send("javastudent-topic",3,null, "Message coming on partition 3 alone while checking for consumer's read");
        template1.send("javastudent-topic",4,null, "Test4");
    }

    public void sendEventsToTopic(Customer customer){
        try {
            CompletableFuture<SendResult<String, Customer>> future = template.send("jawatechie-demo-pojo-obj-send", customer);
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    System.out.println("Sent message=[" + customer.toString() +
                            "] with offset=[" + result.getRecordMetadata().offset() +
                            "] with partition=[" + result.getRecordMetadata().partition() + "]");
                } else {
                    System.out.println("Unable to send message=[" +
                            customer.toString() + "] due to : " + ex.getMessage());
                }
            });
        }catch (Exception e){
            System.out.println("Error while sending message"+e.getMessage());

        }
    }

    public void sendEvents(User user){
        try{
            CompletableFuture<SendResult<String, User>> future = template2.send(topic,user);
            future.whenComplete((result,ex)->{
                if(ex==null) {
                    System.out.println("Sent message=["+user.toString()+
                            "] with offset=["+result.getRecordMetadata().offset()+"] with partition=["+result.getRecordMetadata().partition()+"]");
                }else{
                    System.out.println("Unable to send message=["+user.toString()+"] due to : " + ex.getMessage());
                }
            });

        }catch (Exception e){
            System.out.println("Error while sending message"+e.getMessage());
        }
    }



}
