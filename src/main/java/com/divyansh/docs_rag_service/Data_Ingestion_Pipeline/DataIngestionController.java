package com.divyansh.docs_rag_service.Data_Ingestion_Pipeline;

import java.util.List;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController 
public class DataIngestionController {

    @Autowired 
    private DataIngestionService dataIngestionService;

    @GetMapping("/embedData")
    public String embed_data(){
        dataIngestionService.storeDataAsVector();
        return "Data Embeded Successfully";
    }
}
