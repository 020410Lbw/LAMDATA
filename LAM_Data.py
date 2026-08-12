import streamlit as st
import pandas as pd
import plotly.express as px
import os
import glob
import re
import time
import concurrent.futures
import io

from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.http import MediaIoBaseDownload

# ================= 1. 全局设置与路径 =================
st.set_page_config(page_title="产线缺陷数据统计看板", page_icon="📊", layout="wide")

DRIVE_FOLDER_ID = '1a3SGuuk7dAh2Gtw8EruVCTdP8XFrhbJO'
CREDENTIALS_FILE = 'credentials.json'
DATA_CACHE_FOLDER = "./DriveDataCache"
MASTER_FILE = "master_summary_data.csv"


# ================= 2. 云端同步引擎 (极致稳定单线程版) =================
def get_drive_service():
    """初始化并授权 Google Drive 服务"""
    SCOPES = ['https://www.googleapis.com/auth/drive.readonly']
    try:
        creds = service_account.Credentials.from_service_account_file(CREDENTIALS_FILE, scopes=SCOPES)
        return build('drive', 'v3', credentials=creds)
    except Exception as e:
        st.error(f"Google 认证失败: {e}")
        return None


def download_file(service, file_id, file_name, max_retries=3):
    """带自动重试机制的单文件下载"""
    file_path = os.path.join(DATA_CACHE_FOLDER, file_name)
    for attempt in range(max_retries):
        try:
            request = service.files().get_media(fileId=file_id)
            fh = io.FileIO(file_path, 'wb')
            downloader = MediaIoBaseDownload(fh, request)
            done = False
            while not done:
                status, done = downloader.next_chunk()
            return file_path
        except Exception as e:
            time.sleep(2)
            if attempt == max_retries - 1:
                return None
    return None


def sync_cloud_data(progress_bar, status_text):
    """单线程排队下载，保障连接稳定"""
    if not os.path.exists(DATA_CACHE_FOLDER):
        os.makedirs(DATA_CACHE_FOLDER)

    service = get_drive_service()
    if not service: return False

    status_text.text("正在获取云端文件列表...")
    cloud_files = []
    page_token = None
    while True:
        results = service.files().list(
            q=f"'{DRIVE_FOLDER_ID}' in parents and trashed=false and name contains '.csv'",
            pageSize=1000, fields="nextPageToken, files(id, name)", pageToken=page_token
        ).execute()
        cloud_files.extend(results.get('files', []))
        page_token = results.get('nextPageToken', None)
        if page_token is None: break

    local_files = set(os.listdir(DATA_CACHE_FOLDER))
    files_to_download = [f for f in cloud_files if f['name'] not in local_files]
    total_new = len(files_to_download)

    if total_new == 0:
        status_text.text("云端没有新数据，无需下载。")
        return True

    downloaded_count = 0
    for f in files_to_download:
        download_file(service, f['id'], f['name'])
        downloaded_count += 1
        progress_bar.progress(downloaded_count / total_new)
        status_text.text(f"正在下载 (安全稳定模式): {downloaded_count} / {total_new}")

    return True


# ================= 3. 数据处理引擎 (精准解析 UTF-16 Tab格式 + 假瑕疵过滤) =================
def process_single_file(file):
    try:
        # 抛弃穷举，直接对症下药读取 UTF-16 和 Tab 制表符
        df = pd.read_csv(file, header=None, usecols=[0, 1], names=['Key', 'Value'],
                         sep='\t', encoding='utf-16', on_bad_lines='skip')
    except Exception:
        return None

    if df.empty:
        return None

    # 清理列里的多余空格
    df['Key'] = df['Key'].astype(str).str.strip()
    df['Value'] = df['Value'].astype(str).str.strip()

    # --- 第一部分：提取属性 (Header) ---
    header_idx = df[df['Key'] == 'Defect Index'].index
    if header_idx.empty:
        return None

    split_idx = header_idx[0]
    header_df = df.iloc[:split_idx]
    header_dict = dict(zip(header_df['Key'], header_df['Value']))

    cat = header_dict.get('Product', '未知类别')
    roll_num = header_dict.get('Roll number', '未知')
    roll_length = pd.to_numeric(header_dict.get('Roll length', 0), errors='coerce')
    start_time_str = header_dict.get('Start date/time', '')

    # 提取日期 (处理格式: 09.08.2026 -> 日.月.年)
    date_str = '未知日期'
    match = re.search(r'(\d{2})[./-](\d{2})[./-](\d{4})', str(start_time_str))
    if match:
        d, m, y = match.groups()
        date_str = f"{y}-{m}-{d}"  # 统一转换为 YYYY-MM-DD

    # --- 第二部分：提取缺陷明细 (Defects) ---
    defects_df = df.iloc[split_idx + 1:]
    all_defects = defects_df['Value']

    # 核心逻辑：去除所有的 nan、空值，以及系统生成的“假瑕疵”标记
    ignore_list = ['other', 'start inspection', 'stop inspection', 'start date/time', 'end date/time']
    valid_defects = all_defects[
        (all_defects.notna()) &
        (all_defects.astype(str).str.strip() != '') &
        (~all_defects.astype(str).str.lower().isin(ignore_list))
        ]

    defect_counts = valid_defects.value_counts().to_dict()
    total_defects = sum(defect_counts.values())
    defect_rate = round((total_defects / roll_length * 1000), 2) if (roll_length and roll_length > 0) else 0

    result = {
        '文件名': os.path.basename(file),
        '卷号': roll_num,
        '产品类别': cat,
        '生产日期': date_str,
        '总长度': roll_length if roll_length else 0,
        '总缺陷数': total_defects,
        '每千米缺陷数': defect_rate
    }
    result.update(defect_counts)

    return result


def update_master_database():
    all_files = glob.glob(os.path.join(DATA_CACHE_FOLDER, "*.csv"))
    valid_results = []

    with concurrent.futures.ThreadPoolExecutor(max_workers=16) as executor:
        results = executor.map(process_single_file, all_files)
        for res in results:
            if res is not None:
                valid_results.append(res)

    if valid_results:
        master_df = pd.DataFrame(valid_results)
        master_df = master_df.fillna(0)
        master_df.to_csv(MASTER_FILE, index=False, encoding='utf-8-sig')
        return len(all_files), len(master_df)
    return 0, 0


# ================= 4. 数据提取 =================
@st.cache_data
def load_master_data():
    if not os.path.exists(MASTER_FILE):
        return pd.DataFrame()
    return pd.read_csv(MASTER_FILE)


# ================= 5. 网页UI与交互 =================
st.title("📊 生产线瑕疵数据 - 按卷级精度分析看板")

df_master = load_master_data()

# 动态获取数据表中除了基础属性以外的缺陷列名
fixed_cols = ['文件名', '卷号', '产品类别', '生产日期', '总长度', '总缺陷数', '每千米缺陷数']
if not df_master.empty:
    defect_cols = [c for c in df_master.columns if c not in fixed_cols]
else:
    defect_cols = []

with st.sidebar:
    st.header("⚙️ 云端数据同步")
    if 'sync_msg' in st.session_state:
        st.success(st.session_state['sync_msg'])
        st.toast("🎉 " + st.session_state['sync_msg'])
        del st.session_state['sync_msg']

    if st.button("☁️ 同步最新数据并解析卷号", use_container_width=True):
        progress_bar = st.progress(0)
        status_text = st.empty()

        sync_success = sync_cloud_data(progress_bar, status_text)
        if sync_success:
            status_text.text("正在深度解析全新格式的文件数据...")
            file_count, row_count = update_master_database()
            st.cache_data.clear()

            status_text.empty()
            progress_bar.empty()
            st.session_state['sync_msg'] = f"解析完成！共发现 {file_count} 份文件，成功提取 {row_count:,} 卷有效数据。"
            st.rerun()

    st.markdown("---")

    st.header("📅 时间筛选")
    df_filtered = df_master.copy()

    if not df_master.empty:
        df_master['真实日期'] = pd.to_datetime(df_master['生产日期'], errors='coerce')
        valid_dates = df_master['真实日期'].dropna()

        if not valid_dates.empty:
            min_date = valid_dates.min().date()
            max_date = valid_dates.max().date()

            selected_dates = st.date_input(
                "请选择分析的时间区间：", value=(min_date, max_date), min_value=min_date, max_value=max_date
            )

            if len(selected_dates) == 2:
                start_date, end_date = selected_dates
                mask = (df_master['真实日期'].dt.date >= start_date) & (df_master['真实日期'].dt.date <= end_date)
                df_filtered = df_master[mask]
            else:
                st.warning("请选择结束日期...")

if df_master.empty:
    st.warning("本地尚无数据。请点击左侧的同步按钮生成数据库！")
elif df_filtered.empty:
    st.warning("⚠️ 在您选择的日期范围内，没有任何产线数据，请扩大时间范围。")
else:
    categories = sorted(df_filtered['产品类别'].unique().tolist())
    options = ["🌐 整体总览"] + [f"📦 {cat}" for cat in categories]
    selected_view = st.selectbox("📂 请选择要查看的数据层级：", options, index=0)
    st.markdown("---")

    if selected_view == "🌐 整体总览":
        summary_df = df_filtered.groupby('产品类别').agg({
            '文件名': 'count',
            '总长度': 'sum',
            '总缺陷数': 'sum'
        }).rename(columns={'文件名': '分析卷数'}).reset_index()
        summary_df['每千米缺陷数'] = round((summary_df['总缺陷数'] / summary_df['总长度'] * 1000), 2)

        # ================= 指标卡片区 (统一单位与格式) =================
        c1, c2, c3, c4 = st.columns(4)

        # 1. 产出卷数 (单位: 卷)
        c1.metric("区间内产出总卷数", f"{len(df_filtered):,} 卷")

        # 2. 产线长度 (将米除以1000转换为千米，保留1位小数，单位: 千米)
        total_length_km = summary_df['总长度'].sum() / 1000
        c2.metric("区间产线长度", f"{total_length_km:,.1f} 千米")

        # 3. 有效缺陷总数 (单位: 个)
        total_defects = summary_df['总缺陷数'].sum()
        c3.metric("有效缺陷总计 (已过滤)", f"{total_defects:,.0f} 个")

        # 4. 平均缺陷率 (总缺陷数 ÷ 总千米数，单位: 次/千米)
        overall_avg = round(total_defects / total_length_km, 2) if total_length_km > 0 else 0
        c4.metric("区间平均缺陷率", f"{overall_avg} 次/千米")

        st.markdown("<br>", unsafe_allow_html=True)

        chart_col1, chart_col2 = st.columns(2)
        with chart_col1:
            st.subheader("📈 各产品线：平均缺陷率对比")
            if not summary_df.empty:
                fig_bar = px.bar(summary_df.sort_values("每千米缺陷数", ascending=False), x='产品类别',
                                 y='每千米缺陷数', color='产品类别', text='每千米缺陷数', template="plotly_white")
                fig_bar.update_traces(textposition='outside')
                st.plotly_chart(fig_bar, use_container_width=True)

        with chart_col2:
            st.subheader("📦 各单卷品控稳定性 (对数箱线图)")
            valid_df = df_filtered[df_filtered['总长度'] > 50].copy()

            if not valid_df.empty:
                # 核心技巧：为 0 缺陷的卷材增加极小的底噪（0.01），防止在对数坐标中消失
                valid_df['展示用缺陷率'] = valid_df['每千米缺陷数'].apply(lambda x: x if x > 0 else 0.01)

                # 绘制图表，Y轴使用带有偏移量的列，但鼠标悬浮时(hover_data)展示真实的【每千米缺陷数】
                fig_box = px.box(valid_df, x='产品类别', y='展示用缺陷率', color='产品类别',
                                 template="plotly_white", points="outliers",
                                 hover_data={'展示用缺陷率': False, '每千米缺陷数': True, '卷号': True})

                # 强制 Y 轴转换为对数坐标 (Logarithmic Scale)
                fig_box.update_layout(
                    yaxis_type="log",
                    yaxis_title="每千米缺陷数 (Log10 对数缩放)",
                    yaxis_tickformat="g"  # 自动优化对数刻度显示
                )

                st.plotly_chart(fig_box, use_container_width=True)


    else:
        target_cat = selected_view.replace("📦 ", "")
        cat_df = df_filtered[df_filtered['产品类别'] == target_cat]
        cat_df = cat_df[cat_df['总长度'] > 0]
        cat_length_km = cat_df['总长度'].sum() / 1000
        cat_defects = cat_df['总缺陷数'].sum()
        cat_avg_defect = round(cat_defects / cat_length_km, 2) if cat_length_km > 0 else 0
        st.subheader(f"[{target_cat}] 核心数据指标")
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("该区间产出卷数", f"{len(cat_df):,} 卷")
        c2.metric("该区间产线长度", f"{cat_length_km:,.1f} 千米")
        c3.metric("有效缺陷总计", f"{cat_defects:,.0f} 个")
        c4.metric("区间平均缺陷率", f"{cat_avg_defect} 次/千米")
        st.markdown("<br>", unsafe_allow_html=True)
        row1_col1, row1_col2 = st.columns(2)
        with row1_col1:
            st.subheader("🍩 缺陷类型构成占比")
            if defect_cols:
                raw_cat_counts = cat_df[defect_cols].sum().to_dict()
                clean_cat_counts = {k: v for k, v in raw_cat_counts.items() if v > 0}
                if sum(clean_cat_counts.values()) > 0:
                    fig_pie_cat = px.pie(names=list(clean_cat_counts.keys()), values=list(clean_cat_counts.values()),
                                         hole=0.45, template="plotly_white")
                    fig_pie_cat.update_traces(textposition='inside', textinfo='percent+label',
                                              insidetextorientation='radial')
                    st.plotly_chart(fig_pie_cat, use_container_width=True)
                else:
                    st.info("剔除无效数据后，该类别下未检测到真实缺陷。")

        with row1_col2:
            st.subheader("🚨 Top 10 异常卷材溯源 (最差批次)")
            if not cat_df.empty:
                # 找出缺陷率最高的 Top 10 卷
                top10_df = cat_df.nlargest(10, '每千米缺陷数')
                if defect_cols:
                    available_defect_cols = [c for c in defect_cols if c in top10_df.columns and top10_df[c].sum() > 0]
                    if available_defect_cols:
                        # 宽表转长表用于绘制多色堆叠柱状图
                        melted_df = top10_df.melt(id_vars=['卷号', '生产日期', '每千米缺陷数'],
                                                  value_vars=available_defect_cols,
                                                  var_name='缺陷类型', value_name='数量')
                        melted_df = melted_df[melted_df['数量'] > 0]

                        fig_bar_top = px.bar(melted_df, x='卷号', y='数量', color='缺陷类型',
                                             hover_data=['生产日期', '每千米缺陷数'],
                                             template="plotly_white")
                        fig_bar_top.update_layout(xaxis_type='category', xaxis_title="异常卷号 (缺陷率 Top 10)")
                        st.plotly_chart(fig_bar_top, use_container_width=True)
                    else:
                        st.info("Top 10 卷材中无具体的缺陷明细数据。")
                else:
                    st.info("无具体缺陷明细数据。")

        st.markdown("<br>", unsafe_allow_html=True)

        st.subheader("⏱️ 产线运行控制图 (单卷缺陷率时序趋势)")

        # 复制数据并尝试将卷号转为数字以便于正确排序（保证时序正确）
        trend_df = cat_df.copy()
        trend_df['排序卷号'] = pd.to_numeric(trend_df['卷号'], errors='coerce').fillna(0)

        # 按生产日期和卷号进行排序，还原产线真实的生产时间线
        trend_df = trend_df.sort_values(by=['生产日期', '排序卷号'])

        if len(trend_df) > 0:
            # 计算这一批次的整体平均缺陷率
            overall_avg = trend_df['每千米缺陷数'].mean()

            # 以单卷为颗粒度绘制运行折线图
            fig_run = px.line(trend_df, x='卷号', y='每千米缺陷数', markers=True,
                              hover_data=['生产日期', '总缺陷数', '总长度'],
                              template="plotly_white")

            fig_run.update_traces(line_color="#1f77b4", line_width=2, marker=dict(size=8))

            # 添加一条醒目的红色虚线作为“平均线”
            fig_run.add_hline(y=overall_avg, line_dash="dash", line_color="red",
                              annotation_text=f"平均线: {overall_avg:.2f}",
                              annotation_position="top right",
                              annotation_font=dict(color="red"))

            # 优化 X 轴显示，使其按照离散的分类显示卷号，防止卷号变成诡异的小数
            fig_run.update_layout(xaxis_type='category', xaxis_title="生产先后顺序 (卷号)")

            st.plotly_chart(fig_run, use_container_width=True)
        else:
            st.info("无法生成运行趋势图。")