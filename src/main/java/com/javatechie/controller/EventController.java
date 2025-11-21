package com.javatechie.controller;

import com.javatechie.dto.Customer;
import com.javatechie.dto.User;
import com.javatechie.service.KafkaMessagePublisher;
import com.javatechie.util.CsvReaderUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.ArrayList;
import java.util.List;

@RestController
@RequestMapping("/producer-app")
public class EventController {
        @Autowired
        private KafkaMessagePublisher publisher;

        @GetMapping("/publish/{message}")
        public ResponseEntity<?> publishMessage(@PathVariable String message){
            try{
                for(int i=0; i<=100;i++){
                    publisher.sendMessageToTopicOnParticularPartition(message+" : "+i);
                }

                return ResponseEntity.ok("Message published successfully");
        }catch(Exception e){
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .build();
            }

        }

        @PostMapping("/publish")
        public void sendEvents(@RequestBody Customer customer){
            publisher.sendEventsToTopic(customer);
        }

        @PostMapping("/publishNew")
        public ResponseEntity<?> publishEvent(@RequestBody User user){
            try{
                List<User> users = CsvReaderUtils.readDataFromCsv();
                users.forEach( usr -> publisher.sendEvents(usr));
                return ResponseEntity.ok("Event published successfully");
            }catch(Exception e){
                return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .build();
            }
        }

}
