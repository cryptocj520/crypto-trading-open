# Git 认证配置指南

## 当前状态

✅ 已配置：
- `credential.helper=osxkeychain` (macOS 凭证存储)
- 远程仓库：`https://github.com/siran-wen/crypto-trading-open.git`

❌ 需要配置：
- Git 用户名和邮箱（如果未设置）
- GitHub 认证（Personal Access Token 或 SSH 密钥）

---

## 方法 1：使用 Personal Access Token（推荐，最简单）

### 步骤 1：配置 Git 用户信息（如果未设置）

```bash
git config --global user.name "Your Name"
git config --global user.email "your_email@example.com"
```

### 步骤 2：在 GitHub 创建 Personal Access Token

1. 登录 GitHub：https://github.com
2. 进入：**Settings** → **Developer settings** → **Personal access tokens** → **Tokens (classic)**
3. 点击 **Generate new token (classic)**
4. 设置：
   - **Note**: `crypto-trading-open` (描述用途)
   - **Expiration**: 选择过期时间（建议 90 天或 No expiration）
   - **Scopes**: 勾选 `repo` (完整仓库访问权限)
5. 点击 **Generate token**
6. **重要**：复制生成的 token（只显示一次，格式类似：`ghp_xxxxxxxxxxxxxxxxxxxx`）

### 步骤 3：使用 Token 进行 Push

```bash
git push origin main
```

当提示输入密码时：
- **Username**: 输入您的 GitHub 用户名
- **Password**: 输入刚才复制的 Personal Access Token（不是 GitHub 密码）

macOS 的 `osxkeychain` 会自动保存凭证，之后不需要再次输入。

---

## 方法 2：使用 SSH 密钥（更安全，推荐长期使用）

### 步骤 1：生成 SSH 密钥

```bash
# 生成新的 SSH 密钥（使用您的 GitHub 邮箱）
ssh-keygen -t ed25519 -C "your_email@example.com"

# 如果系统不支持 ed25519，使用 RSA
ssh-keygen -t rsa -b 4096 -C "your_email@example.com"

# 按 Enter 使用默认路径 (~/.ssh/id_ed25519)
# 可以设置密码保护（可选，直接 Enter 跳过）
```

### 步骤 2：将 SSH 公钥添加到 GitHub

```bash
# 复制公钥内容
cat ~/.ssh/id_ed25519.pub
# 或
cat ~/.ssh/id_rsa.pub
```

然后：
1. 登录 GitHub：https://github.com
2. 进入：**Settings** → **SSH and GPG keys**
3. 点击 **New SSH key**
4. 设置：
   - **Title**: `MacBook Pro` (或您的设备名称)
   - **Key**: 粘贴刚才复制的公钥内容
5. 点击 **Add SSH key**

### 步骤 3：测试 SSH 连接

```bash
ssh -T git@github.com
```

如果看到 `Hi username! You've successfully authenticated...` 说明配置成功。

### 步骤 4：更改远程仓库 URL 为 SSH

```bash
cd /Users/a123/Desktop/网格/crypto-trading-open
git remote set-url origin git@github.com:siran-wen/crypto-trading-open.git

# 验证
git remote -v
```

### 步骤 5：使用 SSH Push

```bash
git push origin main
```

现在不需要输入用户名和密码了！

---

## 方法 3：使用 GitHub CLI（可选）

```bash
# 安装 GitHub CLI
brew install gh

# 登录
gh auth login

# 选择 GitHub.com
# 选择 HTTPS 或 SSH
# 按照提示完成认证
```

---

## 验证配置

### 检查 Git 配置

```bash
# 查看所有配置
git config --list

# 查看用户信息
git config user.name
git config user.email

# 查看远程仓库
git remote -v
```

### 测试 Push

```bash
# 先添加一些文件
git add .gitignore
git commit -m "chore: 添加 .gitignore 文件"

# 测试 push
git push origin main
```

---

## 常见问题

### Q1: 提示 "Permission denied (publickey)"
**原因**：SSH 密钥未正确配置或未添加到 GitHub

**解决**：
1. 检查 SSH 密钥是否存在：`ls -la ~/.ssh/`
2. 检查是否添加到 GitHub：`ssh -T git@github.com`
3. 如果失败，重新执行方法 2 的步骤

### Q2: 提示 "could not read Username"
**原因**：HTTPS 方式需要认证，但未提供

**解决**：
1. 使用 Personal Access Token（方法 1）
2. 或切换到 SSH 方式（方法 2）

### Q3: Token 过期怎么办？
**解决**：
1. 在 GitHub 重新生成新的 Token
2. 删除旧的凭证：`git credential-osxkeychain erase`
3. 重新 push，输入新的 Token

### Q4: 如何查看已保存的凭证？
```bash
# macOS
git credential-osxkeychain get
# 输入：
# protocol=https
# host=github.com
# (按两次 Enter)
```

---

## 推荐配置

对于 macOS 用户，推荐使用 **方法 2（SSH）**：
- ✅ 更安全（密钥加密）
- ✅ 一次配置，长期使用
- ✅ 不需要每次输入密码
- ✅ 支持多个 GitHub 账户

---

## 快速配置脚本

### SSH 方式一键配置

```bash
#!/bin/bash
# 生成 SSH 密钥（如果不存在）
if [ ! -f ~/.ssh/id_ed25519 ]; then
    read -p "请输入您的 GitHub 邮箱: " email
    ssh-keygen -t ed25519 -C "$email" -f ~/.ssh/id_ed25519 -N ""
    echo "✅ SSH 密钥已生成"
fi

# 显示公钥
echo "📋 请复制以下公钥并添加到 GitHub:"
echo "=================================="
cat ~/.ssh/id_ed25519.pub
echo "=================================="
echo ""
echo "1. 访问: https://github.com/settings/keys"
echo "2. 点击 'New SSH key'"
echo "3. 粘贴上面的公钥"
echo "4. 点击 'Add SSH key'"
echo ""
read -p "按 Enter 继续..."

# 更改远程仓库 URL
git remote set-url origin git@github.com:siran-wen/crypto-trading-open.git
echo "✅ 远程仓库 URL 已更改为 SSH"

# 测试连接
echo "🔍 测试 SSH 连接..."
ssh -T git@github.com
```

---

## 总结

**最简单的方式**：使用 Personal Access Token（方法 1）
- 只需在 GitHub 生成 Token
- Push 时输入 Token 作为密码
- macOS 会自动保存

**最推荐的方式**：使用 SSH 密钥（方法 2）
- 一次配置，长期使用
- 更安全，更方便

