import asyncio
import hashlib
import os
from pathlib import Path
import aiohttp

API_BASE = "http://localhost:8000"
CHUNK_SIZE = 5 * 1024 * 1024


def calculate_md5(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def calculate_file_md5(file_path: Path) -> str:
    hash_md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(4096), b""):
            hash_md5.update(chunk)
    return hash_md5.hexdigest()


async def test_full_upload():
    print("=== 测试1: 完整大文件上传 ===")
    
    test_file = Path("test_large_file.bin")
    file_size = 12 * 1024 * 1024
    print(f"创建测试文件: {file_size / 1024 / 1024:.1f} MB")
    
    with open(test_file, "wb") as f:
        f.write(os.urandom(file_size))
    
    file_hash = calculate_file_md5(test_file)
    print(f"文件 MD5: {file_hash}")
    
    async with aiohttp.ClientSession() as session:
        print("初始化上传...")
        async with session.post(
            f"{API_BASE}/upload/init",
            data={"filename": test_file.name, "filesize": file_size, "chunkSize": CHUNK_SIZE}
        ) as resp:
            init_data = await resp.json()
            upload_id = init_data["uploadId"]
            total_chunks = init_data["totalChunks"]
            print(f"uploadId: {upload_id}, totalChunks: {total_chunks}")
        
        print("上传所有分片...")
        with open(test_file, "rb") as f:
            for i in range(total_chunks):
                chunk_data = f.read(CHUNK_SIZE)
                chunk_hash = calculate_md5(chunk_data)
                
                data = aiohttp.FormData()
                data.add_field("chunk", chunk_data, filename=f"chunk_{i}")
                data.add_field("chunkHash", chunk_hash)
                
                async with session.post(
                    f"{API_BASE}/upload/chunk/{upload_id}/{i}",
                    data=data
                ) as resp:
                    if resp.status != 200:
                        print(f"分片 {i} 上传失败: {resp.status}")
                        return False
                    print(f"分片 {i + 1}/{total_chunks} 上传成功")
        
        print("检查上传进度...")
        async with session.get(f"{API_BASE}/upload/progress/{upload_id}") as resp:
            progress = await resp.json()
            print(f"进度: {progress['percentage']}%, 已上传分片: {len(progress['uploadedChunks'])}")
            assert len(progress["uploadedChunks"]) == total_chunks, "分片数量不匹配"
        
        print("合并分片...")
        async with session.post(
            f"{API_BASE}/upload/merge/{upload_id}",
            data={"fileHash": file_hash}
        ) as resp:
            if resp.status != 200:
                error_text = await resp.text()
                print(f"合并失败: {resp.status} - {error_text}")
                return False
            merge_data = await resp.json()
            print(f"合并成功! 文件URL: {merge_data['url']}")
        
        print("下载并验证文件...")
        async with session.get(f"{API_BASE}{merge_data['url']}") as resp:
            downloaded_data = await resp.read()
            
            download_path = Path("downloaded_test_file.bin")
            with open(download_path, "wb") as f:
                f.write(downloaded_data)
            
            downloaded_hash = calculate_file_md5(download_path)
            assert downloaded_hash == file_hash, "下载文件校验和不匹配"
            print(f"下载文件验证成功! MD5: {downloaded_hash}")
            
            download_path.unlink()
        
        print("✓ 完整大文件上传测试通过!")
        test_file.unlink()
        return True


async def test_resume_upload():
    print("\n=== 测试2: 断点续传 ===")
    
    test_file = Path("test_resume_file.bin")
    file_size = 12 * 1024 * 1024
    
    with open(test_file, "wb") as f:
        f.write(os.urandom(file_size))
    
    file_hash = calculate_file_md5(test_file)
    
    async with aiohttp.ClientSession() as session:
        print("初始化上传...")
        async with session.post(
            f"{API_BASE}/upload/init",
            data={"filename": test_file.name, "filesize": file_size, "chunkSize": CHUNK_SIZE}
        ) as resp:
            init_data = await resp.json()
            upload_id = init_data["uploadId"]
            total_chunks = init_data["totalChunks"]
        
        print(f"上传前 2 个分片, 然后中断...")
        chunks_to_upload_first = 2
        with open(test_file, "rb") as f:
            for i in range(chunks_to_upload_first):
                chunk_data = f.read(CHUNK_SIZE)
                chunk_hash = calculate_md5(chunk_data)
                
                data = aiohttp.FormData()
                data.add_field("chunk", chunk_data, filename=f"chunk_{i}")
                data.add_field("chunkHash", chunk_hash)
                
                async with session.post(
                    f"{API_BASE}/upload/chunk/{upload_id}/{i}",
                    data=data
                ) as resp:
                    assert resp.status == 200, f"分片 {i} 上传失败"
        
        print("等待会话持久化...")
        await asyncio.sleep(3)
        
        print("检查进度...")
        async with session.get(f"{API_BASE}/upload/progress/{upload_id}") as resp:
            progress = await resp.json()
            print(f"当前进度: {progress['percentage']}%")
            assert len(progress["uploadedChunks"]) == chunks_to_upload_first, "已上传分片数不对"
        
        print(f"继续上传剩余 {total_chunks - chunks_to_upload_first} 个分片...")
        with open(test_file, "rb") as f:
            f.seek(chunks_to_upload_first * CHUNK_SIZE)
            for i in range(chunks_to_upload_first, total_chunks):
                chunk_data = f.read(CHUNK_SIZE)
                chunk_hash = calculate_md5(chunk_data)
                
                data = aiohttp.FormData()
                data.add_field("chunk", chunk_data, filename=f"chunk_{i}")
                data.add_field("chunkHash", chunk_hash)
                
                async with session.post(
                    f"{API_BASE}/upload/chunk/{upload_id}/{i}",
                    data=data
                ) as resp:
                    assert resp.status == 200, f"分片 {i} 上传失败"
                    print(f"分片 {i + 1}/{total_chunks} 继续上传成功")
        
        print("合并分片...")
        async with session.post(
            f"{API_BASE}/upload/merge/{upload_id}",
            data={"fileHash": file_hash}
        ) as resp:
            assert resp.status == 200, "合并失败"
            merge_data = await resp.json()
        
        print("下载并验证文件...")
        async with session.get(f"{API_BASE}{merge_data['url']}") as resp:
            downloaded_data = await resp.read()
            downloaded_hash = hashlib.md5(downloaded_data).hexdigest()
            assert downloaded_hash == file_hash, "MD5不匹配"
            print(f"MD5验证成功!")
        
        print("✓ 断点续传测试通过!")
        test_file.unlink()
        return True


async def test_cancel_upload():
    print("\n=== 测试3: 取消上传 ===")
    
    test_file = Path("test_cancel_file.bin")
    file_size = 6 * 1024 * 1024
    
    with open(test_file, "wb") as f:
        f.write(os.urandom(file_size))
    
    async with aiohttp.ClientSession() as session:
        print("初始化上传...")
        async with session.post(
            f"{API_BASE}/upload/init",
            data={"filename": test_file.name, "filesize": file_size, "chunkSize": CHUNK_SIZE}
        ) as resp:
            init_data = await resp.json()
            upload_id = init_data["uploadId"]
            total_chunks = init_data["totalChunks"]
        
        print("上传1个分片...")
        with open(test_file, "rb") as f:
            chunk_data = f.read(CHUNK_SIZE)
            chunk_hash = calculate_md5(chunk_data)
            
            data = aiohttp.FormData()
            data.add_field("chunk", chunk_data, filename="chunk_0")
            data.add_field("chunkHash", chunk_hash)
            
            async with session.post(
                f"{API_BASE}/upload/chunk/{upload_id}/0",
                data=data
            ) as resp:
                assert resp.status == 200
        
        print("检查分片目录存在...")
        chunk_dir = Path("uploads") / upload_id
        assert chunk_dir.exists(), "分片目录应该存在"
        assert (chunk_dir / "chunk_0").exists(), "分片文件应该存在"
        
        print("取消上传...")
        async with session.post(f"{API_BASE}/upload/cancel/{upload_id}") as resp:
            assert resp.status == 200
        
        await asyncio.sleep(0.5)
        assert not chunk_dir.exists(), "取消后分片目录应该被删除"
        
        print("重复取消应该幂等...")
        async with session.post(f"{API_BASE}/upload/cancel/{upload_id}") as resp:
            assert resp.status == 200, "重复取消应该返回成功"
        
        print("✓ 取消上传测试通过!")
        test_file.unlink()
        return True


async def test_hash_mismatch():
    print("\n=== 测试4: MD5校验错误 ===")
    
    test_file = Path("test_hash_file.bin")
    file_size = 6 * 1024 * 1024
    
    with open(test_file, "wb") as f:
        f.write(os.urandom(file_size))
    
    async with aiohttp.ClientSession() as session:
        print("初始化上传...")
        async with session.post(
            f"{API_BASE}/upload/init",
            data={"filename": test_file.name, "filesize": file_size, "chunkSize": CHUNK_SIZE}
        ) as resp:
            init_data = await resp.json()
            upload_id = init_data["uploadId"]
        
        print("上传错误MD5的分片...")
        with open(test_file, "rb") as f:
            chunk_data = f.read(CHUNK_SIZE)
            
            data = aiohttp.FormData()
            data.add_field("chunk", chunk_data, filename="chunk_0")
            data.add_field("chunkHash", "wronghash1234567890123456789012")
            
            async with session.post(
                f"{API_BASE}/upload/chunk/{upload_id}/0",
                data=data
            ) as resp:
                assert resp.status == 400, f"MD5不匹配应该返回400, 实际: {resp.status}"
                print(f"✓ 正确返回错误: {resp.status}")
        
        print("✓ MD5校验测试通过!")
        test_file.unlink()
        return True


async def main():
    print("开始大文件断点续传端到端测试...\n")
    
    try:
        all_passed = True
        
        all_passed &= await test_full_upload()
        all_passed &= await test_resume_upload()
        all_passed &= await test_cancel_upload()
        all_passed &= await test_hash_mismatch()
        
        print("\n" + "="*50)
        if all_passed:
            print("✓ 所有测试通过!")
        else:
            print("✗ 部分测试失败!")
        
    except Exception as e:
        print(f"\n✗ 测试异常: {e}")
        import traceback
        traceback.print_exc()


if __name__ == "__main__":
    asyncio.run(main())
