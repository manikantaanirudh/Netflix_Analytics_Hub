"""
Netflix Analytics Dashboard - Enterprise Streamlit + Snowflake Native App
A creative, interactive dashboard for exploring Netflix content with rich UI/UX
Author: Senior Streamlit Developer
"""

import streamlit as st
import pandas as pd
import altair as alt
from datetime import datetime, date
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, count, countDistinct, max as max_, min as min_
import json

# ============================================================================
# PAGE CONFIGURATION
# ============================================================================

st.set_page_config(
    page_title="Netflix Analytics Hub",
    page_icon="🎬",
    layout="wide",
    initial_sidebar_state="expanded"
)

# ============================================================================
# CUSTOM CSS FOR ENHANCED UI/UX
# ============================================================================

def apply_custom_styling():
    """Apply custom CSS for beautiful UI"""
    st.markdown("""
        <style>
        /* Main container styling */
        .main {
            padding: 0rem 1rem;
        }
        
        /* Custom card styling */
        .metric-card {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            padding: 20px;
            border-radius: 10px;
            box-shadow: 0 4px 6px rgba(0, 0, 0, 0.1);
            color: white;
            text-align: center;
            margin: 10px 0;
        }
        
        .info-card {
            background: linear-gradient(135deg, #f093fb 0%, #f5576c 100%);
            padding: 15px;
            border-radius: 8px;
            margin: 10px 0;
            color: white;
        }
        
        .success-card {
            background: linear-gradient(135deg, #4facfe 0%, #00f2fe 100%);
            padding: 15px;
            border-radius: 8px;
            margin: 10px 0;
            color: white;
        }
        
        /* Header styling */
        .big-header {
            font-size: 2.5rem;
            font-weight: bold;
            color: #E50914;
            text-align: center;
            margin-bottom: 10px;
        }
        
        .sub-header {
            font-size: 1.8rem;
            font-weight: 600;
            color: #564d4d;
            margin-top: 20px;
            margin-bottom: 10px;
        }
        
        /* Sidebar styling */
        [data-testid="stSidebar"] {
            background: linear-gradient(180deg, #1a1a1a 0%, #2d2d2d 100%);
        }
        
        /* Sidebar text colors */
        [data-testid="stSidebar"] .css-1d391kg,
        [data-testid="stSidebar"] .st-emotion-cache-16idsys p,
        [data-testid="stSidebar"] h1,
        [data-testid="stSidebar"] h2,
        [data-testid="stSidebar"] h3,
        [data-testid="stSidebar"] label,
        [data-testid="stSidebar"] .st-emotion-cache-1kyxreq,
        section[data-testid="stSidebar"] label,
        section[data-testid="stSidebar"] p,
        section[data-testid="stSidebar"] span {
            color: #ffffff !important;
        }
        
        /* Sidebar markdown */
        [data-testid="stSidebar"] .stMarkdown {
            color: #ffffff;
        }
        
        /* Sidebar caption */
        [data-testid="stSidebar"] .caption {
            color: #cccccc !important;
        }
        
        /* Radio buttons in sidebar */
        [data-testid="stSidebar"] [data-testid="stMarkdownContainer"] {
            color: #ffffff;
        }
        
        /* Button styling */
        .stButton>button {
            width: 100%;
            border-radius: 5px;
            font-weight: 600;
            transition: all 0.3s ease;
        }
        
        .stButton>button:hover {
            transform: translateY(-2px);
            box-shadow: 0 4px 8px rgba(0, 0, 0, 0.2);
        }
        
        /* Sidebar dividers */
        [data-testid="stSidebar"] hr {
            border-color: #555555;
            margin: 1rem 0;
        }
        
        /* Sidebar expander */
        [data-testid="stSidebar"] .streamlit-expanderHeader {
            color: #ffffff !important;
            background-color: rgba(255, 255, 255, 0.1);
            border-radius: 5px;
        }
        
        /* Make sidebar text more visible */
        [data-testid="stSidebar"] * {
            color: #ffffff;
        }
        
        /* Override any dark text */
        section[data-testid="stSidebar"] {
            color: #ffffff;
        }
        
        /* Metric container */
        [data-testid="stMetricValue"] {
            font-size: 2rem;
            font-weight: bold;
        }
        </style>
    """, unsafe_allow_html=True)

# ============================================================================
# SNOWFLAKE CONNECTION
# ============================================================================

@st.cache_resource
def get_snowpark_session():
    """
    Initialize Snowpark session for Snowflake Native App
    In production, credentials are managed by Snowflake
    """
    try:
        # For Snowflake Streamlit app, session is available via st.connection
        session = st.connection("snowflake").session()
        return session
    except:
        # Fallback for local development
        st.error("⚠️ Unable to connect to Snowflake. Ensure app is running in Snowflake environment.")
        return None

# ============================================================================
# DATABASE INITIALIZATION
# ============================================================================

def initialize_tables(session):
    """Create required tables if they don't exist"""
    if session is None:
        return
    
    try:
        # Create USER_COMMENTS table
        session.sql("""
            CREATE TABLE IF NOT EXISTS NETFLIX_DB.PUBLIC.USER_COMMENTS (
                COMMENT_ID NUMBER AUTOINCREMENT,
                USERNAME VARCHAR(100),
                PAGE_NAME VARCHAR(100),
                COMMENT_TEXT VARCHAR(5000),
                CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                PRIMARY KEY (COMMENT_ID)
            )
        """).collect()
        
        # Create USER_NOTES table
        session.sql("""
            CREATE TABLE IF NOT EXISTS NETFLIX_DB.PUBLIC.USER_NOTES (
                NOTE_ID NUMBER AUTOINCREMENT,
                USERNAME VARCHAR(100),
                NOTE_TITLE VARCHAR(500),
                NOTE_TEXT VARCHAR(5000),
                CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                PRIMARY KEY (NOTE_ID)
            )
        """).collect()
        
        # Create USER_FEEDBACK table
        session.sql("""
            CREATE TABLE IF NOT EXISTS NETFLIX_DB.PUBLIC.USER_FEEDBACK (
                FEEDBACK_ID NUMBER AUTOINCREMENT,
                USERNAME VARCHAR(100),
                RATING NUMBER,
                SUGGESTION VARCHAR(5000),
                CREATED_AT TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                PRIMARY KEY (FEEDBACK_ID)
            )
        """).collect()
        
    except Exception as e:
        st.error(f"Error initializing tables: {str(e)}")

# ============================================================================
# DATA LOADING FUNCTIONS
# ============================================================================

@st.cache_data(ttl=600)
def load_netflix_data(_session):
    """Load Netflix titles data from Snowflake"""
    if _session is None:
        return pd.DataFrame()
    
    try:
        query = """
            SELECT *
            FROM NETFLIX_DB.PUBLIC.NETFLIX_TITLES
        """
        df = _session.sql(query).to_pandas()
        
        # Convert column names to lowercase for consistency
        df.columns = df.columns.str.lower()
        
        # Clean and prepare data
        df['date_added'] = pd.to_datetime(df['date_added'], errors='coerce')
        df['release_year'] = pd.to_numeric(df['release_year'], errors='coerce')
        
        return df
    except Exception as e:
        st.error(f"Error loading Netflix data: {str(e)}")
        return pd.DataFrame()

def load_user_data(_session, table_name):
    """Load user-generated data from Snowflake"""
    if _session is None:
        return pd.DataFrame()
    
    try:
        query = f"SELECT * FROM NETFLIX_DB.PUBLIC.{table_name} ORDER BY CREATED_AT DESC"
        df = _session.sql(query).to_pandas()
        
        # Convert column names to lowercase for consistency
        if not df.empty:
            df.columns = df.columns.str.lower()
        
        return df
    except:
        return pd.DataFrame()

# ============================================================================
# DATA MANIPULATION FUNCTIONS
# ============================================================================

def filter_netflix_data(df, content_type, countries, genres, ratings, year_range):
    """Apply filters to Netflix dataset"""
    filtered_df = df.copy()
    
    # Filter by content type
    if content_type != "All":
        filtered_df = filtered_df[filtered_df['type'] == content_type]
    
    # Filter by countries
    if countries:
        filtered_df = filtered_df[filtered_df['country'].str.contains('|'.join(countries), case=False, na=False)]
    
    # Filter by genres
    if genres:
        filtered_df = filtered_df[filtered_df['listed_in'].str.contains('|'.join(genres), case=False, na=False)]
    
    # Filter by ratings
    if ratings:
        filtered_df = filtered_df[filtered_df['rating'].isin(ratings)]
    
    # Filter by year range
    if year_range:
        filtered_df = filtered_df[
            (filtered_df['release_year'] >= year_range[0]) & 
            (filtered_df['release_year'] <= year_range[1])
        ]
    
    return filtered_df

def get_kpi_metrics(df):
    """Calculate key performance indicators"""
    total_titles = len(df)
    total_movies = len(df[df['type'] == 'Movie'])
    total_tv_shows = len(df[df['type'] == 'TV Show'])
    
    # Get top genre
    all_genres = df['listed_in'].dropna().str.split(', ').explode()
    top_genre = all_genres.value_counts().index[0] if len(all_genres) > 0 else "N/A"
    
    # Get top country
    all_countries = df['country'].dropna().str.split(', ').explode()
    top_country = all_countries.value_counts().index[0] if len(all_countries) > 0 else "N/A"
    
    return {
        'total_titles': total_titles,
        'total_movies': total_movies,
        'total_tv_shows': total_tv_shows,
        'top_genre': top_genre,
        'top_country': top_country
    }

# ============================================================================
# CHART CREATION FUNCTIONS
# ============================================================================

def create_content_type_pie(df):
    """Create pie chart for content types using Altair"""
    type_counts = df['type'].value_counts().reset_index()
    type_counts.columns = ['Type', 'Count']
    
    # Calculate percentages
    type_counts['Percentage'] = (type_counts['Count'] / type_counts['Count'].sum() * 100).round(1)
    
    chart = alt.Chart(type_counts).mark_arc(innerRadius=50).encode(
        theta=alt.Theta(field='Count', type='quantitative'),
        color=alt.Color(field='Type', type='nominal', 
                       scale=alt.Scale(range=['#E50914', '#221f1f'])),
        tooltip=['Type', 'Count', 'Percentage']
    ).properties(
        title='Content Distribution',
        width=400,
        height=400
    )
    
    return chart

def create_top_countries_bar(df, top_n=10):
    """Create bar chart for top countries using Altair"""
    all_countries = df['country'].dropna().str.split(', ').explode()
    top_countries = all_countries.value_counts().head(top_n).reset_index()
    top_countries.columns = ['Country', 'Count']
    
    chart = alt.Chart(top_countries).mark_bar().encode(
        x=alt.X('Count:Q', title='Number of Titles'),
        y=alt.Y('Country:N', sort='-x', title='Country'),
        color=alt.Color('Count:Q', scale=alt.Scale(scheme='reds'), legend=None),
        tooltip=['Country', 'Count']
    ).properties(
        title=f'Top {top_n} Countries by Content',
        width=600,
        height=500
    )
    
    return chart

def create_yearly_trend_line(df):
    """Create line chart for yearly content additions using Altair"""
    df_with_date = df.dropna(subset=['date_added'])
    df_with_date['year_added'] = df_with_date['date_added'].dt.year
    
    yearly_counts = df_with_date.groupby(['year_added', 'type']).size().reset_index(name='count')
    
    chart = alt.Chart(yearly_counts).mark_line(point=True).encode(
        x=alt.X('year_added:O', title='Year'),
        y=alt.Y('count:Q', title='Number of Titles'),
        color=alt.Color('type:N', 
                       scale=alt.Scale(domain=['Movie', 'TV Show'], 
                                     range=['#E50914', '#221f1f']),
                       title='Content Type'),
        tooltip=['year_added', 'type', 'count']
    ).properties(
        title='Content Added Over Time',
        width=700,
        height=400
    )
    
    return chart

def create_rating_distribution_bar(df):
    """Create bar chart for rating distribution using Altair"""
    rating_counts = df['rating'].value_counts().head(10).reset_index()
    rating_counts.columns = ['Rating', 'Count']
    
    chart = alt.Chart(rating_counts).mark_bar().encode(
        x=alt.X('Rating:N', title='Rating'),
        y=alt.Y('Count:Q', title='Number of Titles'),
        color=alt.Color('Count:Q', scale=alt.Scale(scheme='plasma'), legend=None),
        tooltip=['Rating', 'Count']
    ).properties(
        title='Top 10 Content Ratings',
        width=600,
        height=400
    )
    
    return chart

def create_genre_stacked_chart(df):
    """Create stacked area chart for top genres over time using Altair"""
    df_with_date = df.dropna(subset=['date_added'])
    df_with_date['year_added'] = df_with_date['date_added'].dt.year
    
    # Get top 5 genres
    all_genres = df['listed_in'].dropna().str.split(', ').explode()
    top_5_genres = all_genres.value_counts().head(5).index.tolist()
    
    # Create data for each genre
    genre_data = []
    for genre in top_5_genres:
        genre_df = df_with_date[df_with_date['listed_in'].str.contains(genre, case=False, na=False)]
        yearly = genre_df.groupby('year_added').size().reset_index(name='count')
        yearly['genre'] = genre
        genre_data.append(yearly)
    
    if genre_data:
        combined_df = pd.concat(genre_data, ignore_index=True)
        
        chart = alt.Chart(combined_df).mark_area().encode(
            x=alt.X('year_added:O', title='Year'),
            y=alt.Y('count:Q', title='Number of Titles'),
            color=alt.Color('genre:N', title='Genre'),
            tooltip=['year_added', 'genre', 'count']
        ).properties(
            title='Top 5 Genres Over Time',
            width=700,
            height=400
        )
        
        return chart
    
    return alt.Chart(pd.DataFrame()).mark_text().encode(text=alt.value('No data available'))

# ============================================================================
# DATA INSERTION FUNCTIONS
# ============================================================================

def insert_comment(session, username, page_name, comment_text):
    """Insert user comment into Snowflake"""
    try:
        query = f"""
            INSERT INTO NETFLIX_DB.PUBLIC.USER_COMMENTS (USERNAME, PAGE_NAME, COMMENT_TEXT)
            VALUES ('{username}', '{page_name}', '{comment_text.replace("'", "''")}')
        """
        session.sql(query).collect()
        return True
    except Exception as e:
        st.error(f"Error inserting comment: {str(e)}")
        return False

def insert_note(session, username, note_title, note_text):
    """Insert user note into Snowflake"""
    try:
        query = f"""
            INSERT INTO NETFLIX_DB.PUBLIC.USER_NOTES (USERNAME, NOTE_TITLE, NOTE_TEXT)
            VALUES ('{username}', '{note_title.replace("'", "''")}', '{note_text.replace("'", "''")}')
        """
        session.sql(query).collect()
        return True
    except Exception as e:
        st.error(f"Error inserting note: {str(e)}")
        return False

def insert_feedback(session, username, rating, suggestion):
    """Insert user feedback into Snowflake"""
    try:
        query = f"""
            INSERT INTO NETFLIX_DB.PUBLIC.USER_FEEDBACK (USERNAME, RATING, SUGGESTION)
            VALUES ('{username}', {rating}, '{suggestion.replace("'", "''")}')
        """
        session.sql(query).collect()
        return True
    except Exception as e:
        st.error(f"Error inserting feedback: {str(e)}")
        return False

# ============================================================================
# PAGE 1: HOME / OVERVIEW
# ============================================================================

def page_home(session, df):
    """Home page with overview and KPIs"""
    
    # Header
    st.markdown('<div class="big-header">🎬 Netflix Analytics Hub</div>', unsafe_allow_html=True)
    st.markdown("### Welcome to your comprehensive Netflix content analysis platform")
    
    st.markdown("---")
    
    # Introduction section with columns
    col1, col2 = st.columns([2, 1])
    
    with col1:
        st.markdown("### 📊 Platform Overview")
        st.write("""
        This enterprise-grade dashboard provides deep insights into Netflix's content library.
        Explore thousands of movies and TV shows, analyze trends, and share your insights with the team.
        """)
        
        # Feature highlights
        with st.expander("✨ Key Features", expanded=True):
            st.markdown("""
            - **Real-time Analytics**: Interactive charts and metrics
            - **Advanced Filtering**: Multi-dimensional content exploration
            - **User Collaboration**: Notes, comments, and feedback
            - **Data Persistence**: All inputs stored in Snowflake
            - **Beautiful UI**: Modern, responsive design
            """)
    
    with col2:
        st.markdown("### 🎯 Quick Stats")
        
        # Toggle for live data
        show_live = st.toggle("Show Live Data", value=True, help="Toggle to refresh statistics")
        
        if show_live and not df.empty:
            kpis = get_kpi_metrics(df)
            st.metric("Total Titles", f"{kpis['total_titles']:,}")
            st.metric("Movies", f"{kpis['total_movies']:,}")
            st.metric("TV Shows", f"{kpis['total_tv_shows']:,}")
    
    st.markdown("---")
    
    # KPI Cards Section
    if not df.empty:
        st.markdown('<div class="sub-header">📈 Key Performance Indicators</div>', unsafe_allow_html=True)
        
        kpis = get_kpi_metrics(df)
        
        # Create 5 columns for KPIs
        col1, col2, col3, col4, col5 = st.columns(5)
        
        with col1:
            st.metric(
                label="📚 Total Content",
                value=f"{kpis['total_titles']:,}",
                delta="Complete Library"
            )
        
        with col2:
            st.metric(
                label="🎥 Movies",
                value=f"{kpis['total_movies']:,}",
                delta=f"{(kpis['total_movies']/kpis['total_titles']*100):.1f}%"
            )
        
        with col3:
            st.metric(
                label="📺 TV Shows",
                value=f"{kpis['total_tv_shows']:,}",
                delta=f"{(kpis['total_tv_shows']/kpis['total_titles']*100):.1f}%"
            )
        
        with col4:
            st.metric(
                label="🎭 Top Genre",
                value=kpis['top_genre'],
                delta="Most Popular"
            )
        
        with col5:
            st.metric(
                label="🌍 Top Country",
                value=kpis['top_country'],
                delta="Highest Production"
            )
        
        st.markdown("---")
        
        # Visual Overview Section
        st.markdown('<div class="sub-header">📊 Visual Overview</div>', unsafe_allow_html=True)
        
        col1, col2 = st.columns(2)
        
        with col1:
            # Content type pie chart
            fig_pie = create_content_type_pie(df)
            st.altair_chart(fig_pie, use_container_width=True)
        
        with col2:
            # Rating distribution
            fig_rating = create_rating_distribution_bar(df)
            st.altair_chart(fig_rating, use_container_width=True)
        
        # Yearly trends
        st.markdown("### 📅 Content Addition Trends")
        fig_trend = create_yearly_trend_line(df)
        st.altair_chart(fig_trend, use_container_width=True)
    
    # Color picker for theme customization
    st.markdown("---")
    col1, col2, col3 = st.columns([1, 1, 1])
    
    with col2:
        st.markdown("### 🎨 Customize Your Experience")
        accent_color = st.color_picker("Choose Your Accent Color", "#E50914", help="Personalize the dashboard theme")
        if accent_color != "#E50914":
            st.info(f"Selected color: {accent_color} - Feature coming soon!")

# ============================================================================
# PAGE 2: EXPLORE CONTENT
# ============================================================================

def page_explore(session, df):
    """Explore content with advanced filtering"""
    
    st.markdown('<div class="big-header">🔍 Explore Netflix Content</div>', unsafe_allow_html=True)
    st.markdown("### Use advanced filters to discover content")
    
    st.markdown("---")
    
    if df.empty:
        st.warning("No data available. Please check your Snowflake connection.")
        return
    
    # Sidebar filters
    st.sidebar.markdown("## 🎛️ Filter Controls")
    
    # Content type filter
    content_type = st.sidebar.radio(
        "📱 Content Type",
        ["All", "Movie", "TV Show"],
        help="Filter by content type"
    )
    
    # Country multiselect
    all_countries = df['country'].dropna().str.split(', ').explode().unique()
    all_countries = sorted([c for c in all_countries if c])
    
    selected_countries = st.sidebar.multiselect(
        "🌍 Countries",
        options=all_countries[:50],  # Limit for performance
        help="Select one or more countries"
    )
    
    # Genre multiselect
    all_genres = df['listed_in'].dropna().str.split(', ').explode().unique()
    all_genres = sorted([g for g in all_genres if g])
    
    selected_genres = st.sidebar.multiselect(
        "🎭 Genres",
        options=all_genres,
        help="Select one or more genres"
    )
    
    # Rating multiselect
    all_ratings = df['rating'].dropna().unique()
    all_ratings = sorted([r for r in all_ratings if r])
    
    selected_ratings = st.sidebar.multiselect(
        "⭐ Ratings",
        options=all_ratings,
        help="Select content ratings"
    )
    
    # Year range slider
    min_year = int(df['release_year'].min()) if not df['release_year'].isna().all() else 1900
    max_year = int(df['release_year'].max()) if not df['release_year'].isna().all() else 2024
    
    year_range = st.sidebar.slider(
        "📅 Release Year Range",
        min_value=min_year,
        max_value=max_year,
        value=(min_year, max_year),
        help="Filter by release year"
    )
    
    # Date added filter
    st.sidebar.markdown("### 📆 Date Added Filter")
    use_date_filter = st.sidebar.checkbox("Enable Date Filter", help="Filter by when content was added")
    
    if use_date_filter:
        min_date = df['date_added'].min()
        max_date = df['date_added'].max()
        
        if pd.notna(min_date) and pd.notna(max_date):
            start_date = st.sidebar.date_input(
                "Start Date",
                value=min_date,
                min_value=min_date,
                max_value=max_date
            )
            
            end_date = st.sidebar.date_input(
                "End Date",
                value=max_date,
                min_value=min_date,
                max_value=max_date
            )
    
    # Number input for results limit
    results_limit = st.sidebar.number_input(
        "📊 Number of Results to Display",
        min_value=10,
        max_value=1000,
        value=100,
        step=10,
        help="Limit the number of displayed results"
    )
    
    # Apply filters button
    apply_filters = st.sidebar.button("🔄 Apply Filters", type="primary", use_container_width=True)
    
    # Apply filtering
    filtered_df = filter_netflix_data(
        df,
        content_type,
        selected_countries,
        selected_genres,
        selected_ratings,
        year_range
    )
    
    # Additional date filter
    if use_date_filter and pd.notna(min_date) and pd.notna(max_date):
        filtered_df = filtered_df[
            (filtered_df['date_added'] >= pd.to_datetime(start_date)) &
            (filtered_df['date_added'] <= pd.to_datetime(end_date))
        ]
    
    # Main content area
    col1, col2, col3 = st.columns(3)
    
    with col1:
        st.info(f"**Filtered Results:** {len(filtered_df):,} titles")
    
    with col2:
        st.success(f"**Movies:** {len(filtered_df[filtered_df['type'] == 'Movie']):,}")
    
    with col3:
        st.warning(f"**TV Shows:** {len(filtered_df[filtered_df['type'] == 'TV Show']):,}")
    
    st.markdown("---")
    
    # Tabs for different views
    tab1, tab2, tab3 = st.tabs(["📋 Data Table", "📊 Visualizations", "🔎 Search"])
    
    with tab1:
        st.markdown("### 📋 Filtered Content")
        
        # Column selector
        available_columns = ['title', 'type', 'director', 'country', 'release_year', 'rating', 'listed_in', 'description']
        selected_columns = st.multiselect(
            "Select Columns to Display",
            options=available_columns,
            default=['title', 'type', 'country', 'release_year', 'rating'],
            help="Choose which columns to show"
        )
        
        if selected_columns:
            display_df = filtered_df[selected_columns].head(results_limit)
            st.dataframe(display_df, use_container_width=True, height=500)
            
            # Download button
            csv = display_df.to_csv(index=False)
            st.download_button(
                label="📥 Download Filtered Data as CSV",
                data=csv,
                file_name=f"netflix_filtered_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
                mime="text/csv"
            )
    
    with tab2:
        st.markdown("### 📊 Visual Analysis")
        
        if len(filtered_df) > 0:
            col1, col2 = st.columns(2)
            
            with col1:
                # Top countries for filtered data
                fig_countries = create_top_countries_bar(filtered_df, top_n=10)
                st.altair_chart(fig_countries, use_container_width=True)
            
            with col2:
                # Content type distribution
                fig_type = create_content_type_pie(filtered_df)
                st.altair_chart(fig_type, use_container_width=True)
            
            # Genre trends
            st.markdown("### 🎭 Genre Trends Over Time")
            fig_genre = create_genre_stacked_chart(filtered_df)
            st.altair_chart(fig_genre, use_container_width=True)
        else:
            st.warning("No data matches your filters. Please adjust your selections.")
    
    with tab3:
        st.markdown("### 🔎 Advanced Search")
        
        # Text search
        search_term = st.text_input(
            "Search by Title or Description",
            placeholder="Enter search keywords...",
            help="Search across title and description fields"
        )
        
        if search_term:
            search_df = filtered_df[
                filtered_df['title'].str.contains(search_term, case=False, na=False) |
                filtered_df['description'].str.contains(search_term, case=False, na=False)
            ]
            
            st.success(f"Found {len(search_df)} matching titles")
            
            if len(search_df) > 0:
                for idx, row in search_df.head(20).iterrows():
                    with st.expander(f"🎬 {row['title']} ({row['release_year']})"):
                        col1, col2 = st.columns([1, 3])
                        
                        with col1:
                            st.write(f"**Type:** {row['type']}")
                            st.write(f"**Rating:** {row['rating']}")
                            st.write(f"**Year:** {row['release_year']}")
                        
                        with col2:
                            st.write(f"**Description:** {row['description']}")
                            st.write(f"**Genre:** {row['listed_in']}")

# ============================================================================
# PAGE 3: TRENDS & INSIGHTS
# ============================================================================

def page_trends(session, df):
    """Trends and insights page with interactive analytics"""
    
    st.markdown('<div class="big-header">📈 Trends & Insights</div>', unsafe_allow_html=True)
    st.markdown("### Discover patterns and trends in Netflix content")
    
    st.markdown("---")
    
    if df.empty:
        st.warning("No data available for analysis.")
        return
    
    # Analysis type selector
    analysis_type = st.selectbox(
        "📊 Select Analysis Type",
        [
            "Yearly Content Growth",
            "Genre Analysis",
            "Country Production",
            "Rating Distribution",
            "Director Analysis",
            "Custom Analysis"
        ],
        help="Choose the type of trend analysis"
    )
    
    st.markdown("---")
    
    if analysis_type == "Yearly Content Growth":
        st.markdown("### 📅 Content Growth Over Years")
        
        col1, col2 = st.columns([3, 1])
        
        with col2:
            show_movies = st.checkbox("Show Movies", value=True)
            show_tv = st.checkbox("Show TV Shows", value=True)
            chart_type = st.radio("Chart Type", ["Line", "Bar", "Area"])
        
        with col1:
            df_with_date = df.dropna(subset=['date_added'])
            df_with_date['year_added'] = df_with_date['date_added'].dt.year
            
            plot_df = df_with_date.copy()
            
            if not show_movies:
                plot_df = plot_df[plot_df['type'] != 'Movie']
            if not show_tv:
                plot_df = plot_df[plot_df['type'] != 'TV Show']
            
            yearly_counts = plot_df.groupby(['year_added', 'type']).size().reset_index(name='count')
            
            if chart_type == "Line":
                fig = alt.Chart(yearly_counts).mark_line(point=True).encode(
                    x=alt.X('year_added:O', title='Year'),
                    y=alt.Y('count:Q', title='Count'),
                    color='type:N',
                    tooltip=['year_added', 'type', 'count']
                ).properties(height=500, width=700)
            elif chart_type == "Bar":
                fig = alt.Chart(yearly_counts).mark_bar().encode(
                    x=alt.X('year_added:O', title='Year'),
                    y=alt.Y('count:Q', title='Count'),
                    color='type:N',
                    xOffset='type:N',
                    tooltip=['year_added', 'type', 'count']
                ).properties(height=500, width=700)
            else:
                fig = alt.Chart(yearly_counts).mark_area().encode(
                    x=alt.X('year_added:O', title='Year'),
                    y=alt.Y('count:Q', title='Count'),
                    color='type:N',
                    tooltip=['year_added', 'type', 'count']
                ).properties(height=500, width=700)
            
            st.altair_chart(fig, use_container_width=True)
        
        # Statistics
        st.markdown("### 📊 Growth Statistics")
        col1, col2, col3 = st.columns(3)
        
        with col1:
            peak_year = yearly_counts.groupby('year_added')['count'].sum().idxmax()
            st.metric("Peak Year", peak_year, "Highest additions")
        
        with col2:
            avg_yearly = yearly_counts.groupby('year_added')['count'].sum().mean()
            st.metric("Avg Yearly Additions", f"{avg_yearly:.0f}", "Per year")
        
        with col3:
            total_years = yearly_counts['year_added'].nunique()
            st.metric("Years of Data", total_years, "Time span")
    
    elif analysis_type == "Genre Analysis":
        st.markdown("### 🎭 Genre Deep Dive")
        
        # Extract all genres
        all_genres = df['listed_in'].dropna().str.split(', ').explode()
        genre_counts = all_genres.value_counts()
        
        # Top N selector
        top_n = st.slider("Number of Top Genres", min_value=5, max_value=20, value=10)
        
        top_genres = genre_counts.head(top_n).reset_index()
        top_genres.columns = ['Genre', 'Count']
        
        col1, col2 = st.columns(2)
        
        with col1:
            fig = alt.Chart(top_genres).mark_bar().encode(
                x=alt.X('Count:Q', title='Number of Titles'),
                y=alt.Y('Genre:N', sort='-x', title='Genre'),
                color=alt.Color('Count:Q', scale=alt.Scale(scheme='viridis'), legend=None),
                tooltip=['Genre', 'Count']
            ).properties(
                title=f'Top {top_n} Genres',
                height=600,
                width=400
            )
            st.altair_chart(fig, use_container_width=True)
        
        with col2:
            fig = alt.Chart(top_genres).mark_arc(innerRadius=50).encode(
                theta=alt.Theta('Count:Q'),
                color=alt.Color('Genre:N'),
                tooltip=['Genre', 'Count']
            ).properties(
                title='Genre Distribution',
                height=600,
                width=400
            )
            st.altair_chart(fig, use_container_width=True)
        
        # Genre details
        with st.expander("🔍 Explore Specific Genre"):
            selected_genre = st.selectbox("Select Genre", top_genres['Genre'].tolist())
            
            genre_df = df[df['listed_in'].str.contains(selected_genre, case=False, na=False)]
            
            col1, col2, col3 = st.columns(3)
            with col1:
                st.metric("Total Titles", len(genre_df))
            with col2:
                st.metric("Movies", len(genre_df[genre_df['type'] == 'Movie']))
            with col3:
                st.metric("TV Shows", len(genre_df[genre_df['type'] == 'TV Show']))
    
    elif analysis_type == "Country Production":
        st.markdown("### 🌍 Global Content Production")
        
        all_countries = df['country'].dropna().str.split(', ').explode()
        country_counts = all_countries.value_counts()
        
        # Top N selector
        top_n = st.slider("Number of Top Countries", min_value=5, max_value=30, value=15)
        
        top_countries = country_counts.head(top_n)
        
        # Visualization type
        viz_type = st.radio("Visualization", ["Bar Chart", "Treemap", "Both"], horizontal=True)
        
        if viz_type in ["Bar Chart", "Both"]:
            fig = create_top_countries_bar(df, top_n=top_n)
            st.altair_chart(fig, use_container_width=True)
        
        if viz_type in ["Treemap", "Both"]:
            # Altair doesn't support treemap, use hierarchical bar chart instead
            top_countries_df = pd.DataFrame({
                'Country': top_countries.index,
                'Count': top_countries.values
            })
            fig = alt.Chart(top_countries_df).mark_bar().encode(
                x=alt.X('Count:Q', title='Number of Titles'),
                y=alt.Y('Country:N', sort='-x'),
                color=alt.Color('Count:Q', scale=alt.Scale(scheme='greens'), legend=None),
                tooltip=['Country', 'Count']
            ).properties(
                title='Content by Country',
                height=600,
                width=600
            )
            st.altair_chart(fig, use_container_width=True)
    
    elif analysis_type == "Rating Distribution":
        st.markdown("### ⭐ Content Rating Analysis")
        
        rating_counts = df['rating'].value_counts()
        
        col1, col2 = st.columns(2)
        
        with col1:
            fig = create_rating_distribution_bar(df)
            st.altair_chart(fig, use_container_width=True)
        
        with col2:
            # Rating by content type
            rating_type = df.groupby(['rating', 'type']).size().reset_index(name='count')
            
            fig = alt.Chart(rating_type).mark_bar().encode(
                x=alt.X('rating:N', title='Rating'),
                y=alt.Y('count:Q', title='Count'),
                color=alt.Color('type:N', title='Content Type'),
                tooltip=['rating', 'type', 'count']
            ).properties(
                title='Ratings by Content Type',
                height=400,
                width=400
            )
            st.altair_chart(fig, use_container_width=True)
    
    elif analysis_type == "Director Analysis":
        st.markdown("### 🎬 Director Insights")
        
        # Get top directors
        all_directors = df['director'].dropna().str.split(', ').explode()
        director_counts = all_directors.value_counts()
        
        top_n = st.slider("Number of Top Directors", min_value=5, max_value=20, value=10)
        
        top_directors = director_counts.head(top_n).reset_index()
        top_directors.columns = ['Director', 'Count']
        
        fig = alt.Chart(top_directors).mark_bar().encode(
            x=alt.X('Director:N', title='Director'),
            y=alt.Y('Count:Q', title='Number of Titles'),
            color=alt.Color('Count:Q', scale=alt.Scale(scheme='blues'), legend=None),
            tooltip=['Director', 'Count']
        ).properties(
            title=f'Top {top_n} Most Prolific Directors',
            height=500,
            width=700
        )
        st.altair_chart(fig, use_container_width=True)
        
        # Director details
        with st.expander("🔍 Director Profile"):
            selected_director = st.selectbox("Select Director", top_directors['Director'].tolist())
            
            director_df = df[df['director'].str.contains(selected_director, case=False, na=False)]
            
            st.write(f"**{selected_director}** has directed **{len(director_df)}** titles on Netflix")
            
            # Show their content
            st.dataframe(
                director_df[['title', 'type', 'release_year', 'rating', 'listed_in']].head(10),
                use_container_width=True
            )
    
    else:  # Custom Analysis
        st.markdown("### 🔧 Build Your Own Analysis")
        
        col1, col2 = st.columns(2)
        
        with col1:
            x_axis = st.selectbox(
                "X-Axis",
                ['release_year', 'type', 'rating', 'country'],
                help="Select dimension for X-axis"
            )
        
        with col2:
            agg_type = st.selectbox(
                "Aggregation",
                ['Count', 'Percentage'],
                help="How to aggregate data"
            )
        
        chart_style = st.selectbox(
            "Chart Style",
            ['Bar', 'Line', 'Area', 'Pie']
        )
        
        if st.button("🎨 Generate Custom Chart", type="primary"):
            if x_axis == 'country':
                plot_data = df['country'].dropna().str.split(', ').explode().value_counts().head(15)
            else:
                plot_data = df[x_axis].value_counts()
            
            if agg_type == 'Percentage':
                plot_data = (plot_data / plot_data.sum() * 100)
            
            # Convert to DataFrame for Altair
            chart_df = pd.DataFrame({
                'Category': plot_data.index,
                'Value': plot_data.values
            })
            
            if chart_style == 'Bar':
                fig = alt.Chart(chart_df).mark_bar().encode(
                    x=alt.X('Category:N'),
                    y=alt.Y('Value:Q'),
                    tooltip=['Category', 'Value']
                ).properties(height=500, width=700)
            elif chart_style == 'Line':
                fig = alt.Chart(chart_df).mark_line(point=True).encode(
                    x=alt.X('Category:N'),
                    y=alt.Y('Value:Q'),
                    tooltip=['Category', 'Value']
                ).properties(height=500, width=700)
            elif chart_style == 'Area':
                fig = alt.Chart(chart_df).mark_area().encode(
                    x=alt.X('Category:N'),
                    y=alt.Y('Value:Q'),
                    tooltip=['Category', 'Value']
                ).properties(height=500, width=700)
            else:  # Pie
                fig = alt.Chart(chart_df).mark_arc(innerRadius=50).encode(
                    theta=alt.Theta('Value:Q'),
                    color=alt.Color('Category:N'),
                    tooltip=['Category', 'Value']
                ).properties(height=500, width=500)
            
            fig = fig.properties(title=f'{x_axis.title()} Analysis')
            st.altair_chart(fig, use_container_width=True)

# ============================================================================
# PAGE 4: USER NOTES & FEEDBACK
# ============================================================================

def page_notes_feedback(session, df):
    """User notes and feedback page with data capture"""
    
    st.markdown('<div class="big-header">📝 User Notes & Feedback</div>', unsafe_allow_html=True)
    st.markdown("### Share your insights and feedback - stored directly in Snowflake")
    
    st.markdown("---")
    
    # User identification
    username = st.text_input(
        "👤 Your Name",
        placeholder="Enter your name...",
        help="Your identity for storing notes and feedback"
    )
    
    if not username:
        st.info("👆 Please enter your name to continue")
        return
    
    # Tabs for different input types
    tab1, tab2, tab3, tab4 = st.tabs(["✍️ Add Note", "💬 Add Comment", "⭐ Submit Feedback", "📚 View History"])
    
    with tab1:
        st.markdown("### ✍️ Create a New Note")
        st.write("Save your observations and insights about Netflix content")
        
        col1, col2 = st.columns([2, 1])
        
        with col1:
            note_title = st.text_input(
                "Note Title",
                placeholder="e.g., Top Action Movies for Q4",
                help="Give your note a descriptive title",
                key="note_title_input"
            )
            
            note_text = st.text_area(
                "Note Content",
                placeholder="Enter your detailed notes here...",
                height=200,
                help="Your observations, insights, or analysis",
                key="note_text_input"
            )
            
            # Add metadata options
            note_category = st.selectbox(
                "Category",
                ["General", "Content Analysis", "Trend Observation", "Recommendation", "Other"],
                help="Categorize your note"
            )
            
            note_priority = st.radio(
                "Priority",
                ["Low", "Medium", "High"],
                horizontal=True,
                help="Set note priority"
            )
        
        with col2:
            st.markdown("### 💡 Tips")
            st.info("""
            **Good notes include:**
            - Clear titles
            - Specific observations
            - Data references
            - Actionable insights
            """)
            
            # Word count
            if note_text:
                word_count = len(note_text.split())
                st.metric("Word Count", word_count)
        
        # Submit button
        col1, col2, col3 = st.columns([1, 1, 1])
        with col2:
            if st.button("💾 Save Note", type="primary", use_container_width=True):
                if note_title and note_text:
                    # Add metadata to note text
                    full_note = f"[{note_category}] [Priority: {note_priority}]\n\n{note_text}"
                    
                    success = insert_note(session, username, note_title, full_note)
                    if success:
                        st.success("✅ Note saved successfully to Snowflake!")
                        st.balloons()
                    else:
                        st.error("❌ Failed to save note. Please try again.")
                else:
                    st.warning("⚠️ Please fill in both title and content")
    
    with tab2:
        st.markdown("### 💬 Leave a Comment")
        st.write("Share quick thoughts or observations about any page")
        
        col1, col2 = st.columns([2, 1])
        
        with col1:
            page_selection = st.selectbox(
                "Select Page",
                ["Home", "Explore Content", "Trends & Insights", "General"],
                help="Which page is this comment about?"
            )
            
            comment_text = st.text_area(
                "Your Comment",
                placeholder="Share your thoughts...",
                height=150,
                help="Your comment will be stored in Snowflake",
                key="comment_text_input"
            )
            
            # Emoji selector for sentiment
            sentiment = st.radio(
                "Sentiment",
                ["😊 Positive", "😐 Neutral", "😞 Negative"],
                horizontal=True
            )
        
        with col2:
            st.markdown("### 📋 Comment Guidelines")
            st.info("""
            - Be constructive
            - Stay relevant
            - Be respectful
            - Add value
            """)
        
        col1, col2, col3 = st.columns([1, 1, 1])
        with col2:
            if st.button("📤 Post Comment", type="primary", use_container_width=True):
                if comment_text:
                    # Add sentiment to comment
                    full_comment = f"{sentiment}\n\n{comment_text}"
                    
                    success = insert_comment(session, username, page_selection, full_comment)
                    if success:
                        st.success("✅ Comment posted successfully!")
                        st.balloons()
                    else:
                        st.error("❌ Failed to post comment. Please try again.")
                else:
                    st.warning("⚠️ Please enter a comment")
    
    with tab3:
        st.markdown("### ⭐ Submit Feedback")
        st.write("Help us improve the Netflix Analytics Hub")
        
        col1, col2 = st.columns([2, 1])
        
        with col1:
            # Rating slider
            rating = st.slider(
                "Overall Rating",
                min_value=1,
                max_value=10,
                value=5,
                help="Rate your experience (1 = Poor, 10 = Excellent)"
            )
            
            # Visual rating display
            stars = "⭐" * rating
            st.markdown(f"### {stars} ({rating}/10)")
            
            # Feedback categories
            feedback_categories = st.multiselect(
                "What aspects would you like to comment on?",
                ["UI/UX Design", "Data Accuracy", "Performance", "Features", "Usability", "Other"],
                help="Select all that apply"
            )
            
            # Detailed suggestion
            suggestion_text = st.text_area(
                "Your Suggestions",
                placeholder="Tell us how we can improve...",
                height=150,
                help="Your detailed feedback and suggestions",
                key="feedback_text_input"
            )
            
            # Would recommend?
            would_recommend = st.radio(
                "Would you recommend this dashboard to colleagues?",
                ["Yes", "Maybe", "No"],
                horizontal=True
            )
        
        with col2:
            st.markdown("### 🎯 Feedback Impact")
            st.success("""
            Your feedback helps us:
            - Improve features
            - Fix issues
            - Prioritize updates
            - Enhance UX
            """)
            
            if rating >= 8:
                st.balloons()
        
        col1, col2, col3 = st.columns([1, 1, 1])
        with col2:
            if st.button("🚀 Submit Feedback", type="primary", use_container_width=True):
                if suggestion_text:
                    # Compile full feedback
                    full_feedback = f"Rating: {rating}/10\n"
                    full_feedback += f"Categories: {', '.join(feedback_categories)}\n"
                    full_feedback += f"Would Recommend: {would_recommend}\n\n"
                    full_feedback += suggestion_text
                    
                    success = insert_feedback(session, username, rating, full_feedback)
                    if success:
                        st.success("✅ Thank you for your feedback!")
                        st.balloons()
                    else:
                        st.error("❌ Failed to submit feedback. Please try again.")
                else:
                    st.warning("⚠️ Please provide your suggestions")
    
    with tab4:
        st.markdown("### 📚 Your History")
        
        # Toggle between different history types
        history_type = st.radio(
            "View",
            ["My Notes", "My Comments", "My Feedback"],
            horizontal=True
        )
        
        if history_type == "My Notes":
            notes_df = load_user_data(session, "USER_NOTES")
            
            if not notes_df.empty:
                user_notes = notes_df[notes_df['username'] == username]
                
                if not user_notes.empty:
                    st.success(f"You have {len(user_notes)} note(s)")
                    
                    for idx, row in user_notes.iterrows():
                        with st.expander(f"📝 {row['note_title']} - {row['created_at']}"):
                            st.write(row['note_text'])
                else:
                    st.info("You haven't created any notes yet.")
            else:
                st.info("No notes in the system yet.")
        
        elif history_type == "My Comments":
            comments_df = load_user_data(session, "USER_COMMENTS")
            
            if not comments_df.empty:
                user_comments = comments_df[comments_df['username'] == username]
                
                if not user_comments.empty:
                    st.success(f"You have {len(user_comments)} comment(s)")
                    
                    for idx, row in user_comments.iterrows():
                        with st.expander(f"💬 {row['page_name']} - {row['created_at']}"):
                            st.write(row['comment_text'])
                else:
                    st.info("You haven't posted any comments yet.")
            else:
                st.info("No comments in the system yet.")
        
        else:  # My Feedback
            feedback_df = load_user_data(session, "USER_FEEDBACK")
            
            if not feedback_df.empty:
                user_feedback = feedback_df[feedback_df['username'] == username]
                
                if not user_feedback.empty:
                    st.success(f"You have submitted {len(user_feedback)} feedback item(s)")
                    
                    for idx, row in user_feedback.iterrows():
                        with st.expander(f"⭐ Rating: {row['rating']}/10 - {row['created_at']}"):
                            st.write(row['suggestion'])
                else:
                    st.info("You haven't submitted any feedback yet.")
            else:
                st.info("No feedback in the system yet.")

# ============================================================================
# PAGE 5: ADMIN / DATA CAPTURE REVIEW
# ============================================================================

def page_admin(session, df):
    """Admin page to review all user-generated data"""
    
    st.markdown('<div class="big-header">⚙️ Admin Dashboard</div>', unsafe_allow_html=True)
    st.markdown("### Review and manage user-generated content")
    
    st.markdown("---")
    
    # Admin authentication (simple demo)
    admin_password = st.text_input(
        "🔐 Admin Password",
        type="password",
        help="Enter admin password to access this section"
    )
    
    # Simple demo password (in production, use proper authentication)
    if admin_password != "admin123":
        st.warning("🔒 Please enter the admin password to access this page")
        st.info("💡 Demo password: admin123")
        return
    
    st.success("✅ Admin access granted")
    
    st.markdown("---")
    
    # Tabs for different tables
    tab1, tab2, tab3, tab4 = st.tabs([
        "📊 Overview",
        "📝 User Notes",
        "💬 User Comments",
        "⭐ User Feedback"
    ])
    
    with tab1:
        st.markdown("### 📊 Data Capture Overview")
        
        # Load all data
        notes_df = load_user_data(session, "USER_NOTES")
        comments_df = load_user_data(session, "USER_COMMENTS")
        feedback_df = load_user_data(session, "USER_FEEDBACK")
        
        # Summary metrics
        col1, col2, col3, col4 = st.columns(4)
        
        with col1:
            st.metric("Total Notes", len(notes_df), "📝")
        
        with col2:
            st.metric("Total Comments", len(comments_df), "💬")
        
        with col3:
            st.metric("Total Feedback", len(feedback_df), "⭐")
        
        with col4:
            total_users = set()
            if not notes_df.empty:
                total_users.update(notes_df['username'].unique())
            if not comments_df.empty:
                total_users.update(comments_df['username'].unique())
            if not feedback_df.empty:
                total_users.update(feedback_df['username'].unique())
            
            st.metric("Active Users", len(total_users), "👥")
        
        st.markdown("---")
        
        # Activity timeline
        st.markdown("### 📅 Recent Activity")
        
        # Combine all activities
        activities = []
        
        if not notes_df.empty:
            for _, row in notes_df.head(5).iterrows():
                activities.append({
                    'type': '📝 Note',
                    'user': row['username'],
                    'content': row['note_title'],
                    'time': row['created_at']
                })
        
        if not comments_df.empty:
            for _, row in comments_df.head(5).iterrows():
                activities.append({
                    'type': '💬 Comment',
                    'user': row['username'],
                    'content': row['comment_text'][:50] + "...",
                    'time': row['created_at']
                })
        
        if not feedback_df.empty:
            for _, row in feedback_df.head(5).iterrows():
                activities.append({
                    'type': '⭐ Feedback',
                    'user': row['username'],
                    'content': f"Rating: {row['rating']}/10",
                    'time': row['created_at']
                })
        
        # Sort by time
        activities.sort(key=lambda x: x['time'], reverse=True)
        
        for activity in activities[:10]:
            st.markdown(f"""
            **{activity['type']}** by *{activity['user']}* - {activity['time']}
            > {activity['content']}
            """)
        
        st.markdown("---")
        
        # User engagement chart
        if total_users:
            st.markdown("### 👥 User Engagement")
            
            user_stats = []
            for user in total_users:
                notes_count = len(notes_df[notes_df['username'] == user]) if not notes_df.empty else 0
                comments_count = len(comments_df[comments_df['username'] == user]) if not comments_df.empty else 0
                feedback_count = len(feedback_df[feedback_df['username'] == user]) if not feedback_df.empty else 0
                
                user_stats.append({
                    'User': user,
                    'Notes': notes_count,
                    'Comments': comments_count,
                    'Feedback': feedback_count
                })
            
            user_stats_df = pd.DataFrame(user_stats)
            
            # Reshape for Altair grouped bar chart
            user_stats_melted = user_stats_df.melt(
                id_vars='User',
                value_vars=['Notes', 'Comments', 'Feedback'],
                var_name='Activity Type',
                value_name='Count'
            )
            
            fig = alt.Chart(user_stats_melted).mark_bar().encode(
                x=alt.X('User:N', title='User'),
                y=alt.Y('Count:Q', title='Number of Activities'),
                color=alt.Color('Activity Type:N'),
                xOffset='Activity Type:N',
                tooltip=['User', 'Activity Type', 'Count']
            ).properties(
                title='User Activity Breakdown',
                height=400,
                width=600
            )
            st.altair_chart(fig, use_container_width=True)
    
    with tab2:
        st.markdown("### 📝 All User Notes")
        
        notes_df = load_user_data(session, "USER_NOTES")
        
        if not notes_df.empty:
            # Filter options
            col1, col2 = st.columns(2)
            
            with col1:
                search_user = st.text_input("🔍 Search by Username", key="notes_search")
            
            with col2:
                sort_order = st.selectbox("Sort By", ["Newest First", "Oldest First"], key="notes_sort")
            
            # Apply filters
            display_notes = notes_df.copy()
            
            if search_user:
                display_notes = display_notes[
                    display_notes['username'].str.contains(search_user, case=False, na=False)
                ]
            
            if sort_order == "Oldest First":
                display_notes = display_notes.sort_values('created_at', ascending=True)
            
            st.dataframe(display_notes, use_container_width=True, height=400)
            
            # Export option
            csv = display_notes.to_csv(index=False)
            st.download_button(
                "📥 Export Notes as CSV",
                data=csv,
                file_name=f"user_notes_{datetime.now().strftime('%Y%m%d')}.csv",
                mime="text/csv"
            )
            
            # Detailed view
            with st.expander("🔍 View Individual Notes"):
                for idx, row in display_notes.head(10).iterrows():
                    st.markdown(f"**{row['note_title']}** by *{row['username']}*")
                    st.write(row['note_text'])
                    st.caption(f"Created: {row['created_at']}")
                    st.markdown("---")
        else:
            st.info("No notes available yet.")
    
    with tab3:
        st.markdown("### 💬 All User Comments")
        
        comments_df = load_user_data(session, "USER_COMMENTS")
        
        if not comments_df.empty:
            # Filter options
            col1, col2 = st.columns(2)
            
            with col1:
                search_user = st.text_input("🔍 Search by Username", key="comments_search")
            
            with col2:
                filter_page = st.selectbox(
                    "Filter by Page",
                    ["All"] + comments_df['page_name'].unique().tolist(),
                    key="comments_page"
                )
            
            # Apply filters
            display_comments = comments_df.copy()
            
            if search_user:
                display_comments = display_comments[
                    display_comments['username'].str.contains(search_user, case=False, na=False)
                ]
            
            if filter_page != "All":
                display_comments = display_comments[display_comments['page_name'] == filter_page]
            
            st.dataframe(display_comments, use_container_width=True, height=400)
            
            # Export option
            csv = display_comments.to_csv(index=False)
            st.download_button(
                "📥 Export Comments as CSV",
                data=csv,
                file_name=f"user_comments_{datetime.now().strftime('%Y%m%d')}.csv",
                mime="text/csv"
            )
        else:
            st.info("No comments available yet.")
    
    with tab4:
        st.markdown("### ⭐ All User Feedback")
        
        feedback_df = load_user_data(session, "USER_FEEDBACK")
        
        if not feedback_df.empty:
            # Summary stats
            col1, col2, col3 = st.columns(3)
            
            with col1:
                avg_rating = feedback_df['rating'].mean()
                st.metric("Average Rating", f"{avg_rating:.1f}/10", "⭐")
            
            with col2:
                high_ratings = len(feedback_df[feedback_df['rating'] >= 8])
                st.metric("High Ratings (8+)", high_ratings, "👍")
            
            with col3:
                low_ratings = len(feedback_df[feedback_df['rating'] <= 5])
                st.metric("Low Ratings (≤5)", low_ratings, "👎")
            
            # Rating distribution
            fig = alt.Chart(feedback_df).mark_bar(color='#E50914').encode(
                x=alt.X('rating:Q', bin=alt.Bin(maxbins=10), title='Rating'),
                y=alt.Y('count()', title='Number of Feedbacks'),
                tooltip=['rating', 'count()']
            ).properties(
                title='Feedback Rating Distribution',
                height=300,
                width=600
            )
            st.altair_chart(fig, use_container_width=True)
            
            # Detailed feedback
            st.markdown("### 📋 Detailed Feedback")
            
            # Filter by rating
            rating_filter = st.slider(
                "Filter by Rating",
                min_value=1,
                max_value=10,
                value=(1, 10),
                key="feedback_rating_filter"
            )
            
            filtered_feedback = feedback_df[
                (feedback_df['rating'] >= rating_filter[0]) &
                (feedback_df['rating'] <= rating_filter[1])
            ]
            
            st.dataframe(filtered_feedback, use_container_width=True, height=400)
            
            # Export option
            csv = filtered_feedback.to_csv(index=False)
            st.download_button(
                "📥 Export Feedback as CSV",
                data=csv,
                file_name=f"user_feedback_{datetime.now().strftime('%Y%m%d')}.csv",
                mime="text/csv"
            )
        else:
            st.info("No feedback available yet.")

# ============================================================================
# MAIN APPLICATION
# ============================================================================

def main():
    """Main application controller"""
    
    # Apply custom styling
    apply_custom_styling()
    
    # Initialize Snowpark session
    session = get_snowpark_session()
    
    # Initialize tables
    if session:
        initialize_tables(session)
    
    # Load Netflix data
    df = load_netflix_data(session) if session else pd.DataFrame()
    
    # Sidebar navigation
    st.sidebar.markdown("# 🎬 Netflix Analytics")
    st.sidebar.markdown("---")
    
    # Page selector
    page = st.sidebar.radio(
        "Navigate",
        [
            "🏠 Home / Overview",
            "🔍 Explore Content",
            "📈 Trends & Insights",
            "📝 Notes & Feedback",
            "⚙️ Admin Dashboard"
        ],
        label_visibility="collapsed"
    )
    
    st.sidebar.markdown("---")
    
    # Info section
    with st.sidebar.expander("ℹ️ About", expanded=False):
        st.markdown("""
        **Netflix Analytics Hub**
        
        Version: 2.0
        
        Built with:
        - Streamlit
        - Snowflake
        - Snowpark
        - Altair (Charts)
        
        © 2024 Analytics Team
        """)
    
    st.sidebar.markdown("---")
    st.sidebar.caption("💡 Use filters and widgets to explore")
    
    # Route to appropriate page
    if "Home" in page:
        page_home(session, df)
    elif "Explore" in page:
        page_explore(session, df)
    elif "Trends" in page:
        page_trends(session, df)
    elif "Notes" in page:
        page_notes_feedback(session, df)
    elif "Admin" in page:
        page_admin(session, df)

# ============================================================================
# RUN APPLICATION
# ============================================================================

if __name__ == "__main__":
    main()
