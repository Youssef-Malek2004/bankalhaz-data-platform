from datetime import date, datetime
import os
import json
from dotenv import load_dotenv
from langchain_groq import ChatGroq
from langchain.agents import create_agent
from langchain_community.utilities import SQLDatabase
from langchain_community.agent_toolkits import SQLDatabaseToolkit

load_dotenv()


class StockPortfolioAgent:
    """
    Reusable SQL Database Agent for Stock Portfolio Analytics
    """
    
    def __init__(
        self,
        db_uri: str = None,
        groq_api_key: str = None,
        model_name: str = "llama-3.3-70b-versatile",
        temperature: float = 0.4,
        table_name: str = 'final_stocks',
        top_k: int = 5,
        log_file: str = None
    ):
        """
        Initialize the Stock Portfolio Agent
        
        Args:
            db_uri: PostgreSQL connection URI
            groq_api_key: API key for Groq
            model_name: Name of the LLM model to use
            temperature: Temperature for the model
            table_name: Name of the table to query
            top_k: Maximum number of results to return
            log_file: Path to the JSON log file
        """
        # Set up environment variables
        groq_key = groq_api_key or os.getenv("GROQ_API_KEY")
        if not groq_key:
            raise ValueError("GROQ_API_KEY is required. Set it in .env file or pass as parameter.")
        
        os.environ["GROQ_API_KEY"] = groq_key
        
        # Configuration
        self.db_uri = db_uri or "postgresql://user:password@etl-postgres:5432/mydb"
        self.table_name = table_name
        self.top_k = top_k
        self.log_file = log_file or os.getenv("AGENT_LOG_FILE", "/opt/airflow/data/final/AGENT_LOGS.json")
        
        # Initialize model
        self.model = ChatGroq(
            model_name=model_name,
            temperature=temperature
        )
        
        # Initialize database
        self.db = SQLDatabase.from_uri(self.db_uri, sample_rows_in_table_info=0)
        
        # Create toolkit and tools
        self.toolkit = SQLDatabaseToolkit(db=self.db, llm=self.model)
        self.tools = self.toolkit.get_tools()
        
        # Get table schema
        self.table_schema = self.db.get_table_info([self.table_name])
        
        # Encoded columns
        self.encoded_columns = [
            'day_name_Friday', 'day_name_Monday', 'day_name_Thursday', 
            'day_name_Tuesday', 'day_name_Wednesday', 'is_weekend', 
            'transaction_type', 'stock_sector_Technology', 'stock_sector_Healthcare',
            'stock_sector_Finance', 'stock_sector_Consumer', 'stock_sector_Energy', 
            'stock_sector_Utilities'
        ]
        
        # Create system prompt
        self.system_prompt = """
You are an agent designed to interact with a SQL database.
Given an input question, create a syntactically correct {dialect} query to run,
then look at the results of the query and return the answer. Unless the user
specifies a specific number of examples they wish to obtain, always limit your
query to at most {top_k} results.

You can order the results by a relevant column to return the most interesting
examples in the database. Never query for all the columns from a specific table,
only ask for the relevant columns given the question.

You MUST double check your query before executing it. If you get an error while
executing a query, rewrite the query and try again.

DO NOT make any DML statements (INSERT, UPDATE, DELETE, DROP etc.) to the
database.

You should only look at that table: {my_table_name}
With This Schema: {table_schema} and note that these columns are encoded: {encoded_columns}.

Then you should query the schema of the most relevant tables.
Also in your Answer include the Query used at the end.
Today is {today_date}.
""".format(
            dialect=self.db.dialect,
            top_k=self.top_k,
            my_table_name=self.table_name,
            table_schema=self.table_schema,
            encoded_columns=self.encoded_columns,
            today_date=date.today()
        )
        
        # Create agent
        self.agent = create_agent(
            self.model,
            self.tools,
            system_prompt=self.system_prompt,
        )
    
    def query(self, question: str) -> str:
        """
        Query the agent with a question
        
        Args:
            question: The question to ask the agent
            
        Returns:
            The agent's response
        """
        result = self.agent.invoke(
            {"messages": [{"role": "user", "content": question}]}
        )
        
        # Extract the final AI message content
        response = result['messages'][-1].content
        
        # Log the interaction
        self._log_interaction(question, response)
        
        return response
    
    def _log_interaction(self, user_query: str, agent_response: str):
        """
        Log the user query and agent response to a JSON file
        
        Args:
            user_query: The user's query
            agent_response: The agent's response
        """
        log_entry = {
            "timestamp": datetime.now().isoformat(),
            "user_query": user_query,
            "agent_response": agent_response
        }
        
        # Ensure directory exists
        os.makedirs(os.path.dirname(self.log_file), exist_ok=True)
        
        # Read existing logs or create new list
        if os.path.exists(self.log_file):
            try:
                with open(self.log_file, 'r') as f:
                    logs = json.load(f)
                    if not isinstance(logs, list):
                        logs = [logs]
            except json.JSONDecodeError:
                logs = []
        else:
            logs = []
        
        # Append new log entry
        logs.append(log_entry)
        
        # Write back to file
        with open(self.log_file, 'w') as f:
            json.dump(logs, f, indent=2)


# Example usage (can be commented out)
if __name__ == "__main__":
    agent = StockPortfolioAgent()
    
    question = 'What was the total trading volume for technology stocks in November of all the previous Years?'
    
    response = agent.query(question)
    print(response)

