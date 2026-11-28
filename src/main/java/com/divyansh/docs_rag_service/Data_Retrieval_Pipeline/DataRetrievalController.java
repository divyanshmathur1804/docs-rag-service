package com.divyansh.docs_rag_service.Data_Retrieval_Pipeline;

import java.util.List;

import org.springframework.ai.document.Document;
import org.springframework.ai.vectorstore.SearchRequest;
import org.springframework.ai.vectorstore.VectorStore;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import com.divyansh.docs_rag_service.Data_Ingestion_Pipeline.DataIngestionService;

@RestController 
public class DataRetrievalController {

    @Autowired 
    private VectorStore vectorStore;

    @GetMapping("/ask") 
    public List<Document> get_similar_data(@RequestBody String query){
       return vectorStore.similaritySearch(SearchRequest.builder().query(query).build());

    }
}
