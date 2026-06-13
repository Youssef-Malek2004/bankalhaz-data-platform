import streamlit as st
import os
import sys
from datetime import datetime

# Add the src directory to the Python path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ai_agent import StockPortfolioAgent

# Page configuration
st.set_page_config(
    page_title="Stock Portfolio AI Agent",
    page_icon="📊",
    layout="wide"
)

# Title and description
st.title("📊 Stock Portfolio AI Agent")
st.markdown("Ask questions about your stock portfolio data and get intelligent insights!")

# Initialize session state for chat history
if 'messages' not in st.session_state:
    st.session_state.messages = []

if 'agent' not in st.session_state:
    # Initialize agent (uses environment variables from .env)
    try:
        # Check if .env file exists and load it
        from dotenv import load_dotenv
        import os
        
        # Try to load .env from project root
        env_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), '.env')
        load_dotenv(env_path)
        
        # Verify required environment variables
        if not os.getenv("GROQ_API_KEY"):
            st.error("❌ GROQ_API_KEY not found in environment variables!")
            st.info("💡 Please create a `.env` file in the project root with: GROQ_API_KEY=your_key_here")
            st.session_state.agent = None
        else:
            st.session_state.agent = StockPortfolioAgent(
                db_uri=os.getenv("DB_URI", "postgresql://user:password@etl-postgres:5432/mydb"),
                log_file=os.getenv("AGENT_LOG_FILE", "./data/final/AGENT_LOGS.json")
            )
            st.success("✅ Agent initialized successfully!")
    except ValueError as ve:
        st.error(f"❌ Configuration error: {ve}")
        st.info("💡 Make sure your .env file contains GROQ_API_KEY")
        st.session_state.agent = None
    except Exception as e:
        st.error(f"❌ Failed to initialize agent: {e}")
        st.session_state.agent = None

# Sidebar for file upload
with st.sidebar:
    st.header("📁 Upload Prompt File")
    st.markdown("Upload a `.txt` file to use as your prompt")
    
    uploaded_file = st.file_uploader(
        "Choose a text file",
        type=['txt'],
        help="Upload a .txt file containing your question/prompt"
    )
    
    if uploaded_file is not None:
        # Read the file content
        prompt_from_file = uploaded_file.read().decode('utf-8')
        st.text_area("File Content:", prompt_from_file, height=200, disabled=True)
        
        if st.button("Use This Prompt", type="primary"):
            st.session_state.file_prompt = prompt_from_file
            st.success("Prompt loaded! Go to the chat to send it.")
    
    st.divider()
    
    st.header("ℹ️ About")
    st.markdown("""
    This chatbot uses an AI agent to answer questions about your stock portfolio data.
    
    **Features:**
    - Natural language queries
    - SQL database insights
    - Upload .txt files as prompts
    - Conversation history logging
    
    **Example Questions:**
    - What was the total trading volume for technology stocks?
    - Show me the top 5 customers by transaction count
    - What's the average stock price in the energy sector?
    """)
    
    if st.button("Clear Chat History"):
        st.session_state.messages = []
        st.rerun()

# Display chat messages
for message in st.session_state.messages:
    with st.chat_message(message["role"]):
        st.markdown(message["content"])
        if "timestamp" in message:
            st.caption(f"🕒 {message['timestamp']}")

# Handle file prompt if available
if 'file_prompt' in st.session_state and st.session_state.file_prompt:
    prompt = st.session_state.file_prompt
    st.session_state.file_prompt = None  # Clear after using
else:
    # Chat input
    prompt = st.chat_input("Ask a question about your stock portfolio...")

# Process user input
if prompt:
    # Check if agent is initialized
    if st.session_state.agent is None:
        st.error("❌ Agent not initialized. Please check your configuration.")
    else:
        # Add user message to chat history
        timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        st.session_state.messages.append({
            "role": "user",
            "content": prompt,
            "timestamp": timestamp
        })
        
        # Display user message
        with st.chat_message("user"):
            st.markdown(prompt)
            st.caption(f"🕒 {timestamp}")
        
        # Get agent response
        with st.chat_message("assistant"):
            with st.spinner("Thinking... 🤔"):
                try:
                    response = st.session_state.agent.query(prompt)
                    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    
                    st.markdown(response)
                    st.caption(f"🕒 {timestamp}")
                    
                    # Add assistant response to chat history
                    st.session_state.messages.append({
                        "role": "assistant",
                        "content": response,
                        "timestamp": timestamp
                    })
                    
                except Exception as e:
                    error_msg = f"❌ Error: {str(e)}"
                    st.error(error_msg)
                    st.session_state.messages.append({
                        "role": "assistant",
                        "content": error_msg,
                        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    })

# Footer
st.divider()
st.markdown(
    """
    <div style='text-align: center; color: gray;'>
        <small>Stock Portfolio AI Agent | Powered by LangChain & Groq</small>
    </div>
    """,
    unsafe_allow_html=True
)
